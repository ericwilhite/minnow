/** A resident full numeric sort: payload once, typed words once, row-ID LSD, one gather.
 * Refusal/reclamation replays the payload into the existing external sorter before emitting.
 */
import { ownedController, ownedOrNone } from "../signals.js";
import type { PhysicalType } from "../types.js";
import { layoutOf } from "../types.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  type Batch,
  type FlatVector,
  type DictionaryVector,
} from "../vector/vector.js";
import { ColumnStore, TIER_WIDE, type ChunkTransfer } from "./column-store.js";
import {
  isPromise,
  YIELD_INTERVAL_MS,
  type Operator,
  type PushResult,
  type Transfer,
} from "./pipeline.js";
import {
  RadixScratch,
  isByteCollation,
  mergeSortJob,
  mergeSortUint32x1,
  mergeSortUint32x2,
  msdSort4,
  msdStackWords,
} from "./sort-keys.js";
import { lsdSortIds } from "./sort-lsd.js";
import { SLICE_ROWS, Slice, runSliced, type SlicedJob } from "./slices.js";
import { frameTransferList } from "./frame-buffers.js";
import { Charge } from "./spill-pool.js";
import {
  compareColumnarRow,
  computeCommonPrefix,
  encodeDictionaryKey,
  encodeNumericColumns,
  extractTextTuples,
  gatherBytes,
  gatherColumn,
  gatherSource,
  moveGatherColumn,
  partitionNulls,
  rankDictionary,
  retireGatherChunk,
  numericWordCount,
  varlenGatherBytes,
  type GatherColumn,
} from "./sort-columnar-data.js";
import type { SortContext, SortProfile, SortSpec } from "./sort.js";
import { SortKeyCompression, type CompressionStats } from "./sort-compress.js";
import { SortDictionary } from "./sort-dictionary.js";
import type { RecordCheckpoint } from "./record-checkpoint.js";
import type { Loan } from "../memory/governor.js";

interface GeneralSort extends Operator {
  readonly profile: SortProfile;
  readonly closed: Promise<void>;
  reclaim(): void | Promise<void>;
  discard(): void;
  checkpoint(): Promise<RecordCheckpoint>;
}
// At most sixteen active chunk handoffs: closure/Map entries, output descriptors and views.
const META_BYTES = 16 * 1024;
const MAX_INPUT_BYTES = 256 * 1024;
const SMALL_SORT = 2_048;
const COLUMNAR_WINDOW_MIN = 4_096;

function payloadType(type: PhysicalType): boolean {
  return (
    numericWordCount(type) > 0 ||
    type.kind === "text" ||
    type.kind === "bytes" ||
    type.kind === "json" ||
    type.kind === "decimal" ||
    type.kind === "uuid" ||
    type.kind === "interval"
  );
}

function copyTupleIds(
  tuples: Uint32Array,
  ids: Int32Array,
  from: number,
  to: number,
  dstOffset: number,
): void {
  for (let i = from; i < to; i++) ids[dstOffset + i] = tuples[i * 4 + 3] ?? 0;
}

/** Columnar sort eligibility: numeric and C-collation text/bytes keys over supported payloads. */
export function columnarSort(spec: SortSpec): boolean {
  return (
    (spec.limit === null || spec.offset + spec.limit >= COLUMNAR_WINDOW_MIN) &&
    !spec.withTies &&
    spec.keys.length > 0 &&
    spec.keys.length <= 4 &&
    spec.types.length <= 64 &&
    spec.types.every(payloadType) &&
    spec.keys.every((key) => {
      const type = spec.types[key.column];
      return (
        type !== undefined &&
        isByteCollation(key.collation) &&
        (numericWordCount(type) > 0 || type.kind === "text" || type.kind === "bytes")
      );
    })
  );
}

export class ColumnarSortOperator implements Operator {
  readonly #charge: Charge;
  #store: ColumnStore;
  #dictionaries: Array<SortDictionary | null> = [];
  #dictionaryInitialized = false;
  readonly #slice: Slice;
  #abort: AbortController | null = null;
  #aborted = false;
  readonly #onAbort: () => void;
  readonly closed: Promise<void>;
  readonly #resolveClosed: () => void;
  readonly #rejectClosed: (reason: unknown) => void;
  readonly #loans = new Set<Loan>();
  readonly #inflight = new Set<Promise<void>>();
  #deferredFree = 0;
  #fallback: GeneralSort | null = null;
  #working: Promise<void> | null = null;
  #pending: Promise<void> | null = null;
  #reclaiming: Promise<void> | null = null;
  #checkpointWork: Promise<void> | null = null;
  #finishing = false;
  #done = false;
  #reason: unknown;
  #reserved: number;
  #scratchBytes = 0;
  #compression: SortKeyCompression | null = null;
  #compressionStats: CompressionStats | null = null;
  readonly #radixProfile = { passes: 0 };
  #words: Uint32Array[] = [];
  #ids: Int32Array | null = null;
  #temporary: Int32Array | null = null;
  #radix: RadixScratch | null = null;
  #floating: Float64Array | null = null;
  #floatingWords: Uint32Array | null = null;
  #columns: GatherColumn[] = [];
  #rowsOut = 0;
  #columnarRows = 0;

  constructor(
    readonly spec: SortSpec,
    readonly context: SortContext,
    readonly downstream: Operator,
    reserve: number,
    readonly general: (context: SortContext) => GeneralSort,
  ) {
    this.#charge = new Charge(context.grant);
    // Prepay the external sort's minimum. It also bounds this path's histogram/output step.
    // No radix arrays or payload chunks exist before this succeeds.
    if (!this.#charge.allocate(reserve)) throw new RangeError("Columnar sort minimum not admitted");
    this.#reserved = reserve;
    this.#store = new ColumnStore(spec.types, this.#charge);
    this.#slice = new Slice(YIELD_INTERVAL_MS, context.clock);
    let resolve!: () => void, reject!: (reason: unknown) => void;
    this.closed = new Promise<void>((done, failed) => {
      resolve = done;
      reject = failed;
    });
    this.#resolveClosed = resolve;
    this.#rejectClosed = reject;
    this.#onAbort = () => this.abort(context.signal?.reason);
    ownedOrNone(context.signal)?.addEventListener("abort", this.#onAbort, { once: true });
    context.grant.onReclaimRequest(() => this.reclaim());
  }

  get profile(): SortProfile & { readonly columnarRows: number } {
    if (this.#fallback !== null)
      return {
        ...this.#fallback.profile,
        peakHeldBytes: Math.max(this.#charge.peak, this.#fallback.profile.peakHeldBytes),
        columnarRows: this.#columnarRows,
      };
    return {
      mode: "keys",
      rowsIn: this.#store.rows || this.#columnarRows,
      rowsOut: this.#rowsOut,
      rejected: 0,
      compactions: 0,
      runs: 0,
      mergePasses: 0,
      spilledBytes: 0,
      peakHeldBytes: this.#charge.peak,
      loans: 0,
      operandBytes: 0,
      thresholdBytes: 0,
      columnarRows: this.#columnarRows,
      ...(this.#compressionStats === null
        ? {}
        : {
            keyBits: this.#compressionStats.bits,
            packedWords: this.#compressionStats.words,
            rankedKeys: this.#compressionStats.rankedKeys,
            orderedSuffixKeys: this.#compressionStats.orderedSuffixKeys,
            rankRefusals: this.#compressionStats.rankRefusals,
            ...(this.#compressionStats.directDigits === undefined
              ? {}
              : { directDigits: this.#compressionStats.directDigits }),
          }),
      radixPasses: this.#radixProfile.passes,
    };
  }

  #abortSignal(): AbortSignal {
    if (this.#abort === null) {
      this.#abort = ownedController();
      if (this.#aborted) this.#abort.abort(this.#reason);
    }
    return this.#abort.signal;
  }

  #check(): void {
    this.context.signal?.throwIfAborted();
    if (this.#aborted) throw this.#reason;
    if (this.#done) throw new TypeError("Columnar sort is closed");
  }

  #track(work: Promise<void>): Promise<void> {
    const pending = work.catch((error: unknown) => {
      this.abort(error);
      throw error;
    });
    this.#working = pending;
    this.#inflight.add(pending);
    void pending.then(
      () => {
        this.#inflight.delete(pending);
        if (this.#working === pending) this.#working = null;
      },
      () => {
        this.#inflight.delete(pending);
        if (this.#working === pending) this.#working = null;
      },
    );
    return pending;
  }

  #run<T>(job: SlicedJob<T>): T | Promise<T> {
    // runSliced's abort check can throw while a delegated generator still holds native
    // buffers. Close that generator before its owner's charges are released.
    try {
      const result = runSliced(job, this.#slice, () => this.#check());
      if (isPromise(result))
        return result.finally(() => {
          job.return(undefined as T);
        });
      return result;
    } catch (error) {
      job.return(undefined as T);
      throw error;
    }
  }

  *#arrival(batch: Batch): SlicedJob<void> {
    this.#check();
    if (this.#slice.due()) yield;
    let bytes = 0;
    try {
      const isBounded = this.#fallback === null && this.#bounded(batch);
      const prepared = isBounded ? yield* this.#dictionaryBatch(batch) : { batch, bytes: 0 };
      bytes = prepared?.bytes ?? 0;
      const work =
        prepared === null
          ? this.#external().then(() => this.#forward(batch))
          : this.#add(prepared.batch, batch, isBounded);
      if (isPromise(work)) yield work;
    } finally {
      if (bytes) this.#charge.free(bytes);
    }
  }

  *#dictionaryBatch(batch: Batch): SlicedJob<{ batch: Batch; bytes: number } | null> {
    if (
      this.context.columnarDictionaries === false ||
      this.downstream.reclassifiesTransfers !== true
    )
      return { batch, bytes: 0 };
    if (!this.#dictionaryInitialized) {
      this.#dictionaryInitialized = true;
      const types = this.spec.types.slice();
      for (let c = 0; c < types.length; c++) {
        const type = types[c],
          vector = batch.columns[c];
        if (type?.kind !== "text" || vector?.form !== "dictionary") {
          this.#dictionaries.push(null);
          continue;
        }
        const dictionary = new SortDictionary(type, this.#charge);
        this.#dictionaries.push(dictionary);
        if (!dictionary.init()) return null;
        types[c] = { kind: "int32", bits: 32 };
      }
      if (this.#dictionaries.some((d) => d !== null)) {
        this.#store.close();
        this.#store = new ColumnStore(types, this.#charge);
      }
    }
    const count = this.#dictionaries.filter((d) => d !== null).length;
    if (!count) return { batch, bytes: 0 };
    // Codes, plus an all-NULL validity a NULL constant batch may need.
    const bytes = count * (128 + batch.length * 4 + 4 * Math.ceil(batch.length / 32));
    if (!this.#charge.allocate(bytes)) return null;
    let published = false;
    try {
      const columns = batch.columns.slice();
      for (let c = 0; c < this.#dictionaries.length; c++) {
        const dictionary = this.#dictionaries[c];
        if (!dictionary) continue;
        const source = batch.columns[c];
        const codes = new Int32Array(batch.length);
        let validity = source === undefined || source.form === "constant" ? null : source.validity;
        if (source?.form === "dictionary") {
          const translation = yield* dictionary.translate(source.dictionary, this.#slice);
          if (translation === null) return null;
          for (let row = 0; row < batch.length; row++)
            codes[row] = translation[source.codes[row] ?? 0] ?? 0;
        } else if (source?.form === "flat") {
          // A plain stretch of the same column (page/writer.ts turns a chunk plain under memory
          // pressure): its rows join this dictionary, so the batch keeps the columnar route.
          if (!(yield* dictionary.encode(source, batch.selection, codes, this.#slice))) return null;
        } else if (source?.form === "constant") {
          // A group written before the column existed reads its default as one constant.
          const value = source.value;
          if (value.validity !== null && ((value.validity[0] ?? 0) & 1) === 0)
            validity = new Uint32Array(Math.ceil(batch.length / 32));
          else {
            const one = new Int32Array(1);
            if (!(yield* dictionary.encode(value, null, one, this.#slice))) return null;
            codes.fill(one[0] ?? 0);
          }
        } else return null;
        columns[c] = {
          form: "flat",
          type: { kind: "int32", bits: 32 },
          length: source.length,
          validity,
          data: { layout: "i32", values: codes },
        };
        if (this.#slice.due()) yield;
      }
      published = true;
      return { batch: { ...batch, columns }, bytes };
    } finally {
      if (!published) this.#charge.free(bytes);
    }
  }
  #dropDictionaries(): void {
    for (const dictionary of this.#dictionaries) dictionary?.close();
    this.#dictionaries.length = 0;
  }

  #bounded(batch: Batch): boolean {
    if (batch.length > BATCH_ROWS) return false;
    let variableBytes = 0;
    for (const vector of batch.columns) {
      const flat =
        vector.form === "flat"
          ? vector
          : vector.form === "constant"
            ? vector.value
            : vector.dictionary;
      if (flat.data.layout === "varlen") variableBytes += flat.data.bytes.byteLength;
    }
    // Fast check: when the entire batch's varlen storage fits in MAX_INPUT_BYTES, no single row
    // can exceed MAX_INPUT_BYTES either.
    if (variableBytes <= MAX_INPUT_BYTES) return true;
    // Fast per-column upper bound: sum of max single-value length per varlen column.
    // Proves wide batches (e.g. 2048 rows × 150 B) fit in one tight scan per varlen column.
    const sel = batch.selection;
    const count = sel === null ? batch.length : sel.count;
    const rows = sel === null ? null : sel.rows;
    let maxSum = 0;
    for (const vector of batch.columns) {
      let colMax = 0;
      if (vector.form === "flat") {
        if (vector.data.layout !== "varlen") continue;
        const offsets = vector.data.offsets;
        if (rows === null) {
          for (let i = 0; i < count; i++) {
            const len = (offsets[i + 1] ?? 0) - (offsets[i] ?? 0);
            if (len > colMax) colMax = len;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const r = rows[k] ?? 0;
            const len = (offsets[r + 1] ?? 0) - (offsets[r] ?? 0);
            if (len > colMax) colMax = len;
          }
        }
      } else if (vector.form === "constant") {
        if (vector.value.data.layout !== "varlen") continue;
        colMax = (vector.value.data.offsets[1] ?? 0) - (vector.value.data.offsets[0] ?? 0);
      } else {
        if (vector.dictionary.data.layout !== "varlen") continue;
        const offsets = vector.dictionary.data.offsets;
        const dLen = vector.dictionary.length;
        for (let i = 0; i < dLen; i++) {
          const len = (offsets[i + 1] ?? 0) - (offsets[i] ?? 0);
          if (len > colMax) colMax = len;
        }
      }
      maxSum += colMax;
    }
    if (maxSum <= MAX_INPUT_BYTES) return true;
    // Exact per-row fallback only when column maxima sum above MAX_INPUT_BYTES.
    let maxRow = 0;
    for (let k = 0; k < count; k++) {
      const row = rows === null ? k : (rows[k] ?? 0);
      let rowBytes = 0;
      for (const vector of batch.columns) {
        if (vector.form === "flat") {
          if (vector.data.layout === "varlen")
            rowBytes += (vector.data.offsets[row + 1] ?? 0) - (vector.data.offsets[row] ?? 0);
        } else if (vector.form === "constant") {
          if (vector.value.data.layout === "varlen")
            rowBytes += (vector.value.data.offsets[1] ?? 0) - (vector.value.data.offsets[0] ?? 0);
        } else if (vector.dictionary.data.layout === "varlen") {
          const code = vector.codes[row] ?? 0;
          rowBytes +=
            (vector.dictionary.data.offsets[code + 1] ?? 0) -
            (vector.dictionary.data.offsets[code] ?? 0);
        }
      }
      if (rowBytes > maxRow) {
        maxRow = rowBytes;
        if (maxRow > MAX_INPUT_BYTES) return false;
      }
    }
    return true;
  }

  #forward(batch: Batch): void | Promise<void> {
    const fallback = this.#fallback;
    if (fallback === null) throw new TypeError("Missing external sorter");
    return fallback.push(batch) === "blocked" ? fallback.ready() : undefined;
  }

  #add(batch: Batch, original: Batch = batch, bounded = false): void | Promise<void> {
    this.#check();
    if (this.#fallback !== null) return this.#forward(batch);
    if (!bounded && !this.#bounded(batch))
      return this.#external().then(() => this.#forward(original));
    const before = this.#store.rows,
      count = batch.selection?.count ?? batch.length;
    if (this.#store.append(batch.columns, batch.selection?.rows ?? null, 0, count) === count)
      return;
    // Roll back this arrival, so the original borrowed batch can be forwarded without a new
    // uncharged selection buffer or an overlapping/omitted row.
    this.#store.truncate(before);
    return this.#external().then(() => this.#forward(original));
  }

  push(batch: Batch, transfer?: Transfer): PushResult {
    let work: void | Promise<void>;
    try {
      work =
        this.#reclaiming === null
          ? this.#run(this.#arrival(batch))
          : this.#reclaiming.then(() => this.#run(this.#arrival(batch)));
    } catch (error) {
      transfer?.release();
      this.abort(error);
      throw error;
    }
    if (!isPromise(work)) {
      transfer?.release();
      return "ready";
    }
    this.#pending = this.#track(work.finally(() => transfer?.release()));
    return "blocked";
  }
  ready(): Promise<void> {
    const pending = this.#pending ?? Promise.resolve();
    this.#pending = null;
    return pending;
  }

  #dropScratch(): void {
    this.#words.length = 0;
    this.#compression?.close();
    this.#compression = null;
    this.#ids = null;
    this.#temporary = null;
    this.#columns.length = 0;
    this.#radix = null;
    this.#floatingWords = null;
    this.#floating = null;
    if (this.#scratchBytes > 0) this.#charge.free(this.#scratchBytes);
    this.#scratchBytes = 0;
  }
  #releaseReserve(): void {
    if (this.#reserved > 0) this.#charge.free(this.#reserved);
    this.#reserved = 0;
  }

  async #external(): Promise<void> {
    this.#check();
    if (this.#fallback !== null) return;
    this.#dropScratch();
    this.#releaseReserve();
    // Keep the wrapper's reclaim dispatcher and termination fence. The original sorter must
    // not close the shared grant while replay/reclaim still borrows resident payload or pages.
    const grant = new Proxy(this.context.grant, {
      get: (target, property) => {
        if (property === "close" || property === "onReclaimRequest") return () => undefined;
        if (property === "free")
          return (bytes: number) => {
            if (this.#aborted) this.#deferredFree += bytes;
            else target.free(bytes);
          };
        if (property === "release")
          return (bytes: number) => {
            if (!this.#aborted) target.release(bytes);
          };
        if (property === "borrow")
          return async (bytes: number, signal?: AbortSignal): Promise<Loan> => {
            const loan = await target.borrow(bytes, signal);
            this.#loans.add(loan);
            return {
              bytes: loan.bytes,
              repay: () => {
                if (this.#aborted) return;
                loan.repay();
                this.#loans.delete(loan);
              },
            };
          };
        const value: unknown = Reflect.get(target, property);
        return typeof value === "function" ? (value.bind(target) as unknown) : value;
      },
    });
    const fallback = (this.#fallback = this.general({
      ...this.context,
      grant,
      columnar: false,
      signal: this.#abortSignal(),
    }));
    for (let k = 0; k < this.#store.chunkCount; k++) {
      this.#check();
      const columns = this.spec.types.map((_, c) => {
        const vector = this.#store.chunk(c, k);
        return this.#dictionaries[c]?.wrap(vector) ?? vector;
      });
      const length = columns[0]?.length ?? 0;
      if (fallback.push({ length, columns, selection: null }) === "blocked") await fallback.ready();
      // Even immediately-ready replay is part of the shared worker task.
      const pause = this.#run(this.#pause());
      if (isPromise(pause)) await pause;
      // The rows are in the external sort now: their memory is what its next run is built in.
      // Kept to the end, it left the sort no room, and every arriving batch became a run.
      this.#store.dropChunk(k);
    }
    this.#store.close();
    this.#dropDictionaries();
  }
  *#pause(): SlicedJob<void> {
    if (this.#slice.due()) yield;
  }

  /** Convert only at a real cut. Replay is forward and stable within peer keys. */
  checkpoint(): Promise<RecordCheckpoint> {
    if (this.#done || this.#finishing || this.#checkpointWork)
      return Promise.reject(new TypeError("Columnar checkpoint requires an input boundary"));
    const working = this.#working,
      reclaiming = this.#reclaiming;
    const work = (async () => {
      await working;
      await reclaiming;
      this.#check();
      await this.#external();
      this.#check();
      if (!this.#fallback) throw new Error("Missing checkpoint sorter");
      return this.#fallback.checkpoint();
    })();
    const settled = work.then(
      () => undefined,
      () => undefined,
    );
    this.#checkpointWork = settled;
    this.#inflight.add(settled);
    void settled.then(() => {
      this.#inflight.delete(settled);
      if (this.#checkpointWork === settled) this.#checkpointWork = null;
    });
    return work;
  }

  reclaim(): void | Promise<void> {
    if (this.#checkpointWork) return this.#checkpointWork;
    if (this.#done || this.#finishing || this.#aborted) return;
    if (this.#fallback !== null) {
      const work = this.#fallback.reclaim();
      return isPromise(work) ? this.#track(work) : work;
    }
    if (this.#reclaiming !== null) return this.#reclaiming;
    const previous = this.#working;
    const work = (async () => {
      if (previous !== null) await previous;
      if (!this.#done) await this.#external();
    })();
    const pending = work.then(
      () => {
        this.#reclaiming = null;
      },
      (error: unknown) => {
        this.#reclaiming = null;
        // Cancelled by its signal or aborted by its owner: that abort frees this sort's
        // memory. Its reason belongs to its own statement and never answers another
        // statement's request for room.
        const cancelled = this.#done || this.#aborted;
        this.abort(error);
        if (!cancelled) throw error;
      },
    );
    this.#reclaiming = pending;
    return pending;
  }

  *#order(): SlicedJob<boolean> {
    const n = this.#store.rows;
    if (this.spec.offset >= n || this.spec.limit === 0) {
      this.#ids = new Int32Array(0);
      return true;
    }
    for (let c = 0; c < this.spec.types.length; c++) {
      if (this.#store.tier(c) === TIER_WIDE) return false;
    }
    const allFixedKeys = this.spec.keys.every((key) => {
      const type = this.spec.types[key.column];
      return (
        type !== undefined && (numericWordCount(type) > 0 || this.#dictionaries[key.column] != null)
      );
    });
    if (!allFixedKeys) return yield* this.#orderText(n);
    let words = 0;
    let dictScratch = 0;
    const groups: number[] = [];
    for (const key of this.spec.keys) {
      const type = this.spec.types[key.column];
      if (type === undefined) throw new TypeError("Missing key type");
      const dict = this.#dictionaries[key.column];
      const baseWords = dict != null ? 1 : numericWordCount(type);
      const count = baseWords + Number(this.#store.hasNulls(key.column));
      words += count;
      groups.push(count);
      if (dict != null) dictScratch = Math.max(dictScratch, dict.vector().length * 12 + 256);
    }
    const bytes =
      META_BYTES +
      (words + 2) * n * 4 +
      dictScratch +
      // Cached chunk refs/typed views and dynamic-array growth overlap.
      this.spec.types.length * (512 + this.#store.chunkCount * 256);
    if (n > 0x7fff_ffff || !this.#charge.allocate(bytes)) return false;
    this.#scratchBytes = bytes;
    this.#words = Array.from({ length: words }, () => new Uint32Array(n));
    this.#ids = new Int32Array(n);
    this.#temporary = new Int32Array(n);
    this.#floating = new Float64Array(1);
    this.#floatingWords = new Uint32Array(this.#floating.buffer);
    let wordAt = 0;
    for (let k = 0; k < this.spec.keys.length; k++) {
      const key = this.spec.keys[k];
      const count = groups[k] ?? 0;
      if (key === undefined) continue;
      const dict = this.#dictionaries[key.column];
      if (dict != null) {
        const d = dict.vector().length;
        const order = new Int32Array(d);
        const temp = new Int32Array(d);
        const ranks = new Uint32Array(d);
        yield* rankDictionary(dict, key.direction, order, temp, ranks, this.#slice);
        const hasNull = this.#store.hasNulls(key.column);
        const header = hasNull ? (this.#words[wordAt++] ?? null) : null;
        const low = this.#words[wordAt++];
        if (low === undefined) throw new TypeError("Missing dictionary sort word");
        yield* encodeDictionaryKey(this.#store, key, ranks, header, low, this.#slice);
      } else {
        yield* encodeNumericColumns(
          this.#store,
          [key],
          this.#words.slice(wordAt, wordAt + count),
          this.#floating,
          this.#floatingWords,
          this.#slice,
        );
        wordAt += count;
      }
    }
    if (n >= SMALL_SORT) {
      if (this.context.columnarCompression !== false) {
        this.#compression = new SortKeyCompression(this.#charge);
        const selected = yield* this.#compression.pack(this.#words, groups, n, this.#slice);
        if (selected !== null) {
          this.#words = selected;
          this.#compressionStats = { ...this.#compression.stats };
        }
        if (selected === null || this.#compression.stats.directDigits !== undefined) {
          this.#compression.close();
          this.#compression = null;
        }
      }
      // Both histograms remain inside the prepaid minimum, allocated only after its charge.
      this.#radix = new RadixScratch();
      yield* lsdSortIds(
        this.#words,
        this.#ids,
        this.#temporary,
        n,
        this.#slice,
        this.#radix,
        this.#radixProfile,
        (sorted, temporary) => {
          this.#ids = sorted;
          this.#temporary = temporary;
        },
      );
    } else {
      for (let i = 0; i < n; i++) this.#ids[i] = i;
      const w0 = this.#words[0];
      const w1 = this.#words[1];
      if (this.#words.length === 1 && w0 !== undefined) {
        yield* mergeSortUint32x1(this.#ids, this.#temporary, w0, this.#slice);
      } else if (this.#words.length === 2 && w0 !== undefined && w1 !== undefined) {
        yield* mergeSortUint32x2(this.#ids, this.#temporary, w0, w1, this.#slice);
      } else {
        yield* mergeSortJob(
          this.#ids,
          this.#temporary,
          (a, b) => {
            for (const column of this.#words) {
              const x = column[a] ?? 0,
                y = column[b] ?? 0;
              if (x !== y) return x < y ? -1 : 1;
            }
            return 0;
          },
          this.#slice,
        );
      }
    }
    for (let c = 0; c < this.spec.types.length; c++)
      this.#columns.push(yield* gatherSource(this.#store, c, this.#slice));
    // Oversized payloads take the existing progress-loan path, before any output is emitted.
    for (const column of this.#columns)
      if (layoutOf(column.type) === "varlen")
        for (const chunk of column.chunks) {
          if (chunk?.data.layout !== "varlen") throw new TypeError("Invalid varlen payload");
          for (let i = 0; i < chunk.length; i++)
            if ((chunk.data.offsets[i + 1] ?? 0) - (chunk.data.offsets[i] ?? 0) > MAX_INPUT_BYTES)
              return false;
          if (this.#slice.due()) yield;
        }
    return true;
  }

  /** Columnar text sort: raw 12-byte prefix + LCP + 4-word MSD radix + partial radix select. */
  *#orderText(n: number): SlicedJob<boolean> {
    const key0 = this.spec.keys[0];
    if (key0 === undefined) return false;
    const key0Dict = this.#dictionaries[key0.column];
    const key0IsPlainText =
      key0Dict == null &&
      (this.spec.types[key0.column]?.kind === "text" ||
        this.spec.types[key0.column]?.kind === "bytes");
    const nullable0 = this.#store.hasNulls(key0.column);
    const stackWords = msdStackWords(n);
    const dictScratch = key0Dict != null ? key0Dict.vector().length * 12 + 256 : 0;
    const extraWords = key0IsPlainText ? (nullable0 ? n * 4 : 0) : 3 * n * 4;
    const bytes =
      META_BYTES +
      (1 + 4 + 4) * n * 4 +
      stackWords * 4 +
      extraWords +
      dictScratch +
      this.spec.types.length * (512 + this.#store.chunkCount * 256);
    if (n > 0x7fff_ffff || !this.#charge.allocate(bytes)) return false;
    this.#scratchBytes = bytes;
    for (let c = 0; c < this.spec.types.length; c++)
      this.#columns.push(yield* gatherSource(this.#store, c, this.#slice));
    const shift = this.#store.chunkShift;
    const mask = this.#store.chunkMask;
    const ids = (this.#ids = new Int32Array(n));
    const wantLo = Math.min(n, this.spec.offset);
    const wantHi = this.spec.limit === null ? n : Math.min(n, wantLo + this.spec.limit);
    const tuples = new Uint32Array(n * 4);
    const scratch = new Uint32Array(n * 4);
    const stack = new Int32Array(stackWords);
    this.#radix = new RadixScratch();
    const columns = this.#columns;
    const dictionaries = this.#dictionaries;
    const keys = this.spec.keys;
    if (key0IsPlainText) {
      const col0 = columns[key0.column];
      if (col0 === undefined) return false;
      const desc0 = key0.direction === "desc";
      if (nullable0) {
        const nonNullIds = new Int32Array(n);
        const { nullStart, nullCount, nonNullStart, nonNullCount } = yield* partitionNulls(
          col0,
          n,
          key0.nulls === "first",
          ids,
          nonNullIds,
          this.#slice,
        );
        if (
          nullCount > 1 &&
          keys.length > 1 &&
          nullStart < wantHi &&
          nullStart + nullCount > wantLo
        ) {
          const nullSlice = ids.subarray(nullStart, nullStart + nullCount);
          const temp = new Int32Array(scratch.buffer, scratch.byteOffset, nullCount);
          yield* mergeSortJob(
            nullSlice,
            temp,
            (a, b) => compareColumnarRow(columns, dictionaries, keys, 1, -1, a, b, shift, mask),
            this.#slice,
          );
        }
        if (nonNullCount > 0 && nonNullStart < wantHi && nonNullStart + nonNullCount > wantLo) {
          const lcp = yield* computeCommonPrefix(col0, this.#slice);
          yield* extractTextTuples(
            col0,
            nonNullIds,
            nonNullCount,
            lcp,
            desc0,
            shift,
            mask,
            tuples,
            this.#slice,
          );
          const localLo = Math.max(0, wantLo - nonNullStart);
          const localHi = Math.min(nonNullCount, wantHi - nonNullStart);
          yield* msdSort4(
            tuples,
            scratch,
            nonNullCount,
            (a, b) => compareColumnarRow(columns, dictionaries, keys, 0, lcp, a, b, shift, mask),
            this.#slice,
            this.#radix,
            stack,
            localLo,
            localHi,
          );
          for (let at = localLo; at < localHi; at += SLICE_ROWS) {
            copyTupleIds(tuples, ids, at, Math.min(localHi, at + SLICE_ROWS), nonNullStart);
            if (this.#slice.due()) yield;
          }
        }
      } else {
        const lcp = yield* computeCommonPrefix(col0, this.#slice);
        yield* extractTextTuples(col0, null, n, lcp, desc0, shift, mask, tuples, this.#slice);
        yield* msdSort4(
          tuples,
          scratch,
          n,
          (a, b) => compareColumnarRow(columns, dictionaries, keys, 0, lcp, a, b, shift, mask),
          this.#slice,
          this.#radix,
          stack,
          wantLo,
          wantHi,
        );
        for (let at = wantLo; at < wantHi; at += SLICE_ROWS) {
          copyTupleIds(tuples, ids, at, Math.min(wantHi, at + SLICE_ROWS), 0);
          if (this.#slice.due()) yield;
        }
      }
    } else {
      // Leading key is numeric or dictionary-encoded text; a later key is plain text.
      const w0 = new Uint32Array(n);
      const w1 = new Uint32Array(n);
      const w2 = new Uint32Array(n);
      if (key0Dict != null) {
        const d = key0Dict.vector().length;
        const ranks = new Uint32Array(d);
        yield* rankDictionary(
          key0Dict,
          key0.direction,
          new Int32Array(d),
          new Int32Array(d),
          ranks,
          this.#slice,
        );
        if (nullable0) yield* encodeDictionaryKey(this.#store, key0, ranks, w0, w1, this.#slice);
        else yield* encodeDictionaryKey(this.#store, key0, ranks, null, w0, this.#slice);
      } else {
        this.#floating = new Float64Array(1);
        this.#floatingWords = new Uint32Array(this.#floating.buffer);
        const type0 = this.spec.types[key0.column];
        if (type0 === undefined) return false;
        const count0 = numericWordCount(type0) + Number(nullable0);
        const wordSlices = count0 === 1 ? [w0] : count0 === 2 ? [w0, w1] : [w0, w1, w2];
        yield* encodeNumericColumns(
          this.#store,
          [key0],
          wordSlices,
          this.#floating,
          this.#floatingWords,
          this.#slice,
        );
      }
      for (let i = 0; i < n; i++) {
        const at = i * 4;
        tuples[at] = w0[i] ?? 0;
        tuples[at + 1] = w1[i] ?? 0;
        tuples[at + 2] = w2[i] ?? 0;
        tuples[at + 3] = i;
        if ((i & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && this.#slice.due()) yield;
      }
      yield* msdSort4(
        tuples,
        scratch,
        n,
        (a, b) => compareColumnarRow(columns, dictionaries, keys, 1, -1, a, b, shift, mask),
        this.#slice,
        this.#radix,
        stack,
        wantLo,
        wantHi,
      );
      for (let at = wantLo; at < wantHi; at += SLICE_ROWS) {
        copyTupleIds(tuples, ids, at, Math.min(wantHi, at + SLICE_ROWS), 0);
        if (this.#slice.due()) yield;
      }
    }
    return true;
  }

  *#emit(): SlicedJob<void> {
    const ids = this.#ids;
    if (ids === null) throw new TypeError("Missing sort permutation");
    const shift = this.#store.chunkShift,
      mask = this.#store.chunkMask;
    const startAt = Math.min(ids.length, this.spec.offset);
    const stopAt =
      this.spec.limit === null ? ids.length : Math.min(ids.length, startAt + this.spec.limit);
    const canTransfer =
      this.context.columnarOwnership !== false && this.downstream.reclassifiesTransfers === true;
    const emitPool = canTransfer ? null : (this.context.scratchPool ?? null);
    for (let at = startAt; at < stopAt;) {
      let n = Math.min(BATCH_ROWS, stopAt - at),
        sizes: number[],
        bytes: number;
      for (;;) {
        sizes = this.#columns.map((column) =>
          layoutOf(column.type) === "varlen"
            ? varlenGatherBytes(column, ids, at, n, shift, mask)
            : 0,
        );
        bytes =
          META_BYTES +
          this.#columns.reduce(
            (sum, column, c) => sum + gatherBytes(column, n, sizes[c] ?? 0, emitPool),
            0,
          );
        if (bytes <= Math.min(BATCH_TARGET_BYTES, this.#reserved - RadixScratch.BYTES - META_BYTES))
          break;
        if (n === 1) throw new RangeError("Columnar output exceeded its reserved frame");
        n = Math.max(1, n >>> 1);
      }
      // This frame and radix are covered by the admitted reserve, never a progress loan.
      const columns: Array<FlatVector | DictionaryVector> = [];
      const movedChunks: ChunkTransfer[] = [];
      try {
        for (let c = 0; c < this.#columns.length; c++) {
          const column = this.#columns[c];
          if (column === undefined) throw new TypeError("Missing payload column");
          const moved = !canTransfer ? null : moveGatherColumn(column, ids, at, n, shift, mask);
          const gathered =
            moved ?? gatherColumn(column, ids, at, n, shift, mask, sizes[c] ?? 0, emitPool);
          if (moved !== null && canTransfer) {
            const k = (ids[at] ?? 0) >>> shift;
            movedChunks.push(this.#store.transferChunk(c, k, () => retireGatherChunk(column, k)));
          }
          columns.push(this.#dictionaries[c]?.wrap(gathered) ?? gathered);
          if (this.#slice.due()) yield;
        }
        const transfer: Transfer | undefined = !canTransfer
          ? undefined
          : {
              detachableBuffers: new Set(
                frameTransferList({
                  rowCount: n,
                  columns: columns.map((v) =>
                    v.form === "flat"
                      ? v
                      : {
                          form: "dictionary",
                          length: n,
                          codes: v.codes,
                          validity: v.validity,
                          dictionary: 0,
                        },
                  ),
                  dictionaries: [],
                }),
              ),
              detachableBudget: this.context.grant,
              detachableReclassify: true,
              reclassify: (buffers) => this.#retireChunks(movedChunks, buffers),
              // Preserve the next gather's reserve; retire only resident chunk capacities.
              // Copied/refused buffers leave the store when this complete borrow ends.
              release: () => this.#retireChunks(movedChunks),
            };
        if (this.downstream.push({ length: n, columns, selection: null }, transfer) === "blocked")
          yield this.downstream.ready();
        // Only after downstream finishes consuming the non-transferred batch can its
        // internal gather buffers return to the scratch pool.
        if (emitPool !== null) {
          for (const col of columns) {
            if (col.form === "flat") emitPool.giveVectorBuffers(col);
          }
        }
        this.#rowsOut += n;
      } finally {
        columns.length = 0;
      }
      at += n;
      if (this.#slice.due()) yield;
    }
  }

  #retireChunks(chunks: readonly ChunkTransfer[], buffers?: ReadonlySet<ArrayBuffer>): void {
    let bytes = 0;
    for (const chunk of chunks)
      bytes += buffers === undefined ? chunk.release() : chunk.reclassify(buffers);
    // Return ordinary idle holding too; the still-allocated next-gather reserve and any
    // loan-backed credit stay put. No ownership event transfers progress-loan credit.
    const grant = this.context.grant;
    const idle = Math.max(0, grant.held - grant.allocated - grant.loaned);
    if (bytes > 0 && idle > 0) grant.release(Math.min(bytes, idle));
  }

  finish(): Promise<void> {
    this.#finishing = true;
    return this.#track(
      (async () => {
        if (this.#reclaiming !== null) await this.#reclaiming;
        this.#check();
        if (this.#fallback === null) {
          const ordered = await this.#run(this.#order());
          if (!ordered) await this.#external();
        }
        if (this.#fallback !== null) {
          await this.#fallback.finish();
          await this.#fallback.closed;
          this.#close();
          return;
        }
        this.#columnarRows = this.#store.rows;
        await this.#run(this.#emit());
        this.#close();
        await this.downstream.finish();
      })(),
    );
  }

  #close(failure?: { readonly reason: unknown }): void {
    if (this.#done) return;
    this.#done = true;
    ownedOrNone(this.context.signal)?.removeEventListener("abort", this.#onAbort);
    this.#dropScratch();
    this.#store.close();
    this.#dropDictionaries();
    this.#releaseReserve();
    if (this.#deferredFree > 0) this.context.grant.free(this.#deferredFree);
    this.#deferredFree = 0;
    for (const loan of this.#loans) loan.repay();
    this.#loans.clear();
    this.context.grant.close();
    if (failure) this.#rejectClosed(failure.reason);
    else this.#resolveClosed();
  }
  discard(): void {
    this.abort(new Error("Columnar sort discarded"));
  }
  abort(reason: unknown): void {
    if (this.#done || this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.#abort?.abort(reason);
    this.#fallback?.abort(reason);
    // A suspended append/replay/downstream still borrows these buffers and their charges.
    void Promise.allSettled([
      Promise.allSettled([...this.#inflight]),
      this.#reclaiming,
      this.#fallback?.closed,
    ]).then((results) => {
      const closed = results[2];
      this.#close(closed.status === "rejected" ? { reason: closed.reason } : undefined);
    });
  }
}
