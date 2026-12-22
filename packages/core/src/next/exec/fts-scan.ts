/** Scan fallback: accumulate exact corpus counts, spill raw columns and compact per-document
 * term stats, then score each frame in a single pass without re-tokenizing documents.
 * No document/token set survives a cell; df is a per-document OR, never a sum over columns.
 */
import {
  FtsStatsAccumulator,
  FtsValueTooLargeError,
  bm25DocumentScore,
  compileAsciiFtsQuery,
  scanAsciiUtf8Cell,
  tokenize,
  termMatches,
  type AsciiFtsQuery,
  type FtsQueryTerm,
} from "../full-text.js";
import type { FtsScanCall } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { BATCH_ROWS, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import { compileExpr, type CompileContext } from "./kernels/compile.js";
import { ftsWorkspace, queryTerms, queryText } from "./kernels/fts.js";
import {
  ExpressionMemoryError,
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type OutputArena,
  type OutputVector,
} from "./kernels/vectors.js";
import { ftsValue, FTS_WORKSPACE_BYTES } from "./fts-value.js";
import { pushAndWait, type Operator, type PushResult, type Transfer } from "./pipeline.js";
import { SortOperator, sortMinimumBytes, type SortContext } from "./sort.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";

const ORDINAL: PhysicalType = { kind: "int64" };
const STATS: PhysicalType = { kind: "bytes" };
const EMPTY: Batch = { length: 1, columns: [], selection: null };
const BM25_K1 = 1.2;
const BM25_B = 0.75;
/** Initial byte capacity of each call's per-batch stats vector (>= BATCH_ROWS so 1B fallback always fits). */
const STATS_INIT_BYTES = 4096;
/** 1-byte sentinel written only if a tight grant refuses staging growth; valid matching rows are >= 3 bytes. */
const STATS_RESCAN_SENTINEL = 0;

function writeVarint(buf: Uint8Array, pos: number, value: number): number {
  let v = value >>> 0;
  while (v >= 0x80) {
    buf[pos++] = (v & 0x7f) | 0x80;
    v >>>= 7;
  }
  buf[pos++] = v;
  return pos;
}

export function ftsScanMinimum(
  types: readonly PhysicalType[],
  calls: number,
  workspace = FTS_WORKSPACE_BYTES,
): number {
  const sortTypes: PhysicalType[] = [...types, ORDINAL];
  for (let i = 0; i < calls; i++) sortTypes.push(STATS);
  return (
    sortMinimumBytes(sortTypes) +
    workspace +
    BATCH_ROWS * 9 +
    calls * (BATCH_ROWS * 13 + 4 + STATS_INIT_BYTES + 8192)
  );
}

interface CorpusCall {
  index: number;
  columns: readonly number[];
  terms: readonly FtsQueryTerm[];
  ascii: AsciiFtsQuery | null;
  freqScratch: Int32Array;
  maskScratch: Int32Array;
  counts: FtsStatsAccumulator;
  statsValidity: Uint32Array;
  statsVector: FlatVector;
  statsBytes: Uint8Array;
  statsOffsets: Int32Array;
  statsPos: number;
  statsLastRow: number;
  idf: Float64Array | null;
}

export class FtsScanOperator implements Operator {
  readonly #sort: SortOperator;
  readonly #slice: Slice;
  readonly #arena: OutputArena;
  readonly #inputCount: number;
  readonly #calls: readonly CorpusCall[];
  readonly #statsVectors: FlatVector[];
  readonly #outputs: readonly OutputVector[];
  readonly #ordinal: FlatVector;
  #nextOrdinal = 0;
  readonly #jobs = new Set<Promise<void>>();
  #pending: Promise<void> = Promise.resolve();
  #aborted = false;
  #reason: unknown;
  #closing: Promise<void> | undefined;
  constructor(
    types: readonly PhysicalType[],
    calls: readonly FtsScanCall[],
    context: CompileContext,
    readonly options: SortContext,
    readonly downstream: Operator,
  ) {
    this.#slice = new Slice(4, options.clock);
    this.#arena = context.arena;
    this.#inputCount = types.length;
    ftsWorkspace(context.arena);
    context.arena.take(calls.length * 8192);
    const statsInitBytes = Math.max(STATS_INIT_BYTES, context.arena.capacity);
    this.#calls = calls.map((call, index) => {
      const terms = queryTerms(queryText(compileExpr(call.query, context).evaluate(EMPTY, null)));
      const stats = context.arena.flat(STATS, statsInitBytes);
      if (stats.vector.data.layout !== "varlen") throw new TypeError("Expected varlen stats");
      return {
        index,
        columns: call.columns,
        terms,
        ascii: compileAsciiFtsQuery(terms),
        freqScratch: new Int32Array(terms.length),
        maskScratch: new Int32Array(1),
        counts: new FtsStatsAccumulator(terms),
        statsValidity: stats.validity,
        statsVector: stats.vector,
        statsBytes: stats.vector.data.bytes,
        statsOffsets: stats.vector.data.offsets,
        statsPos: 0,
        statsLastRow: -1,
        idf: null,
      };
    });
    this.#statsVectors = this.#calls.map((call) => call.statsVector);
    this.#outputs = calls.map(() => context.arena.flat({ kind: "float64" }));
    this.#ordinal = context.arena.flat(ORDINAL).vector;
    const emitter: Operator = {
      push: (batch) => {
        this.#pending = this.#track(this.#emit(batch));
        return "blocked";
      },
      ready: () => this.#pending,
      finish: () => downstream.finish(),
      abort: (reason) => downstream.abort(reason),
    };
    // The sorter owns its buffers, not this enclosing arena/corpus workspace. Keep the
    // enclosing account alive until its document jobs and downstream borrows have drained.
    const grant = new Proxy(options.grant, {
      get(target, key) {
        if (key === "close") return () => undefined;
        const value: unknown = Reflect.get(target, key, target);
        return typeof value === "function"
          ? (value as (...args: unknown[]) => unknown).bind(target)
          : value;
      },
    });
    const sortTypes: PhysicalType[] = [...types, ORDINAL, ...calls.map(() => STATS)];
    this.#sort = new SortOperator(
      {
        types: sortTypes,
        keys: [{ column: types.length, direction: "asc", nulls: "last", collation: null }],
        limit: null,
        offset: 0,
        withTies: false,
      },
      { ...options, grant },
      emitter,
    );
  }
  #check(): void {
    if (this.#aborted) throw this.#reason;
    if (this.options.signal?.aborted) throw this.options.signal.reason;
  }
  #track(job: Promise<void>): Promise<void> {
    this.#jobs.add(job);
    void job.finally(() => this.#jobs.delete(job)).catch(() => undefined);
    return job;
  }
  #growStats(call: CorpusCall, needed: number): boolean {
    const oldBytes = call.statsBytes;
    let nextCap = oldBytes.length;
    while (nextCap < needed) nextCap *= 2;
    const delta = nextCap - oldBytes.length;
    try {
      this.#arena.take(delta);
    } catch (error) {
      if (error instanceof ExpressionMemoryError) return false;
      throw error;
    }
    const grown = new Uint8Array(nextCap);
    grown.set(oldBytes.subarray(0, call.statsPos));
    call.statsBytes = grown;
    const vector: FlatVector = {
      form: "flat",
      type: STATS,
      length: call.statsVector.length,
      validity: call.statsValidity,
      data: {
        layout: "varlen",
        bytes: grown,
        offsets: call.statsOffsets,
      },
    };
    call.statsVector = vector;
    this.#statsVectors[call.index] = vector;
    return true;
  }
  #recordRowStats(
    call: CorpusCall,
    row: number,
    remainingRows: number,
    any: boolean,
    docLength: number,
    mask: number,
    freqs: ArrayLike<number>,
    clearFreqs: boolean,
  ): void {
    const offsets = call.statsOffsets;
    let pos = call.statsPos;
    for (let s = call.statsLastRow + 1; s < row; s++) offsets[s + 1] = pos;
    call.statsLastRow = row;
    if (!any) {
      offsets[row + 1] = pos;
      return;
    }
    call.statsValidity[row >>> 5] = (call.statsValidity[row >>> 5] ?? 0) | (1 << (row & 31));
    if (mask === 0) {
      offsets[row + 1] = pos;
      return;
    }
    // Worst-case varint bytes for this row (docLength + mask + per-term tf) plus 1B reserve per
    // remaining active row in case a tight grant later refuses staging growth.
    const maxRowBytes = 10 + 5 * call.terms.length;
    const needed = pos + maxRowBytes + remainingRows;
    if (needed > call.statsBytes.length && !this.#growStats(call, needed)) {
      call.statsBytes[pos++] = STATS_RESCAN_SENTINEL;
      if (clearFreqs) {
        let m = mask;
        while (m !== 0) {
          const lsb = m & -m;
          call.freqScratch[31 - Math.clz32(lsb)] = 0;
          m ^= lsb;
        }
      }
      call.statsPos = pos;
      offsets[row + 1] = pos;
      return;
    }
    const buf = call.statsBytes;
    pos = writeVarint(buf, pos, docLength);
    pos = writeVarint(buf, pos, mask);
    let m = mask;
    while (m !== 0) {
      const lsb = m & -m;
      const t = 31 - Math.clz32(lsb);
      m ^= lsb;
      pos = writeVarint(buf, pos, freqs[t] ?? 0);
      if (clearFreqs) call.freqScratch[t] = 0;
    }
    call.statsPos = pos;
    offsets[row + 1] = pos;
  }
  /** Evaluates one document synchronously when pure ASCII text, avoiding generator overhead. */
  #documentSync(batch: Batch, row: number, call: CorpusCall): number {
    const ascii = call.ascii;
    if (ascii === null) return -1;
    const freqs = call.freqScratch;
    const maskOut = call.maskScratch;
    maskOut[0] = 0;
    let length = 0;
    let any = false;
    for (const colIdx of call.columns) {
      const input = batch.columns[colIdx];
      if (!input) throw new RangeError("FTS input column vanished");
      if (input.type.kind !== "text") {
        freqs.fill(0);
        return -1;
      }
      if (!isValidSlot(input, row)) continue;
      const data = flatOf(input).data;
      if (data.layout !== "varlen") {
        freqs.fill(0);
        return -1;
      }
      const slot = slotIndex(input, row);
      const start = data.offsets[slot] ?? 0;
      const end = data.offsets[slot + 1] ?? 0;
      let cellLen: number;
      try {
        cellLen = scanAsciiUtf8Cell(data.bytes, start, end, ascii, freqs, maskOut);
      } catch (error) {
        if (error instanceof FtsValueTooLargeError) continue;
        throw error;
      }
      if (cellLen < 0) {
        freqs.fill(0);
        return -1;
      }
      any = true;
      length += cellLen;
    }
    return any ? length : -2;
  }
  *#document(
    batch: Batch,
    row: number,
    call: CorpusCall,
  ): SlicedJob<{ length: number; frequencies: number[]; any: boolean }> {
    let length = 0,
      any = false;
    const frequencies = new Array<number>(call.terms.length).fill(0);
    for (const column of call.columns) {
      const input = batch.columns[column];
      if (!input) throw new RangeError("FTS input column vanished");
      let text: string | undefined;
      try {
        text = ftsValue(input, row);
      } catch (error) {
        if (error instanceof FtsValueTooLargeError) continue;
        throw error;
      }
      if (text !== undefined) {
        let tokens: readonly string[];
        try {
          tokens = tokenize(text);
        } catch (error) {
          if (error instanceof FtsValueTooLargeError) continue;
          throw error;
        }
        any = true;
        length += tokens.length;
        for (let t = 0; t < tokens.length; t++) {
          const token = tokens[t];
          if (token === undefined) throw new Error("FTS token vanished");
          for (let term = 0; term < call.terms.length; term++) {
            const query = call.terms[term];
            if (!query) throw new Error("FTS query term vanished");
            if (termMatches(token, query)) frequencies[term] = (frequencies[term] ?? 0) + 1;
          }
          if ((t & 63) === 63 && this.#slice.due()) yield;
        }
      }
      if (this.#slice.due()) yield;
    }
    return { length, frequencies, any };
  }
  *#collectRows(batch: Batch): SlicedJob<void> {
    const calls = this.#calls;
    const callCount = calls.length;
    for (let c = 0; c < callCount; c++) {
      const call = calls[c];
      if (!call) continue;
      call.statsValidity.fill(0);
      call.statsVector.validity = call.statsValidity;
      call.statsVector.length = batch.length;
      call.statsOffsets[0] = 0;
      call.statsPos = 0;
      call.statsLastRow = -1;
    }
    const rows = rowsIn(batch.selection),
      count = countIn(batch.selection, batch.length);
    for (let i = 0; i < count; i++) {
      const row = rows[i] ?? 0;
      const remaining = count - 1 - i;
      for (let c = 0; c < callCount; c++) {
        const call = calls[c];
        if (!call) continue;
        const fastLen = this.#documentSync(batch, row, call);
        if (fastLen >= 0) {
          const mask = call.maskScratch[0] ?? 0;
          call.counts.addDocumentCounts(mask, fastLen);
          this.#recordRowStats(call, row, remaining, true, fastLen, mask, call.freqScratch, true);
          continue;
        }
        if (fastLen === -2) {
          call.counts.addDocumentCounts(0, 0);
          this.#recordRowStats(call, row, remaining, false, 0, 0, call.freqScratch, false);
          continue;
        }
        const doc = yield* this.#document(batch, row, call);
        let mask = 0;
        for (let term = 0; term < doc.frequencies.length; term++)
          if (doc.frequencies[term]) mask |= 1 << term;
        call.counts.addDocumentCounts(mask, doc.length);
        this.#recordRowStats(
          call,
          row,
          remaining,
          doc.any,
          doc.length,
          mask,
          doc.frequencies,
          false,
        );
      }
      if ((i & 63) === 63 && this.#slice.due()) yield;
    }
    for (let c = 0; c < callCount; c++) {
      const call = calls[c];
      if (!call) continue;
      const offsets = call.statsOffsets;
      const pos = call.statsPos;
      for (let s = call.statsLastRow + 1; s < batch.length; s++) offsets[s + 1] = pos;
    }
  }
  async #collect(batch: Batch): Promise<void> {
    await runSliced(this.#collectRows(batch), this.#slice, () => this.#check());
    this.#check();
    const ordinal = this.#ordinal;
    if (ordinal.data.layout !== "int64" || ordinal.data.values.repr !== "safe")
      throw new Error("FTS ordinal layout");
    const rows = rowsIn(batch.selection),
      count = countIn(batch.selection, batch.length);
    for (let k = 0; k < count; k++) {
      if (this.#nextOrdinal > Number.MAX_SAFE_INTEGER)
        throw new RangeError("FTS corpus row count overflow");
      ordinal.data.values.values[rows[k] ?? 0] = this.#nextOrdinal++;
    }
    ordinal.length = batch.length;
    if (
      this.#sort.push({
        ...batch,
        columns: [...batch.columns, ordinal, ...this.#statsVectors],
      }) === "blocked"
    )
      await this.#sort.ready();
  }
  *#emitRows(batch: Batch): SlicedJob<void> {
    const inputCount = this.#inputCount;
    for (let c = 0; c < this.#calls.length; c++) {
      const call = this.#calls[c],
        out = this.#outputs[c];
      if (!call || !out) throw new Error("FTS emit buffer vanished");
      const statsVec = batch.columns[inputCount + 1 + c];
      if (!statsVec) throw new RangeError("FTS stats column vanished");
      const statsData = flatOf(statsVec).data;
      if (statsData.layout !== "varlen") throw new TypeError("Expected varlen FTS stats");
      const bytes = statsData.bytes;
      const offsets = statsData.offsets;
      const isFlatStats = statsVec.form === "flat";
      const statsValidity = isFlatStats ? statsVec.validity : null;

      out.vector.length = batch.length;
      if (out.vector.data.layout !== "f64") throw new TypeError("Expected BM25 output");
      const outVals = out.vector.data.values;
      outVals.fill(0, 0, batch.length);
      if (isFlatStats) {
        if (statsValidity === null) {
          out.vector.validity = null;
        } else {
          const words = (batch.length + 31) >>> 5;
          out.validity.set(statsValidity.subarray(0, words));
          out.vector.validity = out.validity;
        }
      } else {
        out.validity.fill(0);
        out.vector.validity = out.validity;
      }
      const stats = call.counts.stats;
      const docCount = stats.docCount;
      const averageLength = docCount === 0 ? 0 : stats.totalTokens / docCount;
      const denomAvg = averageLength === 0 ? 1 : averageLength;
      let idf = call.idf;
      if (idf === null) {
        idf = new Float64Array(call.terms.length);
        for (let t = 0; t < call.terms.length; t++) {
          const df = stats.dfByTerm[t] ?? 0;
          idf[t] =
            df === 0 || docCount === 0 ? 0 : Math.log(1 + (docCount - df + 0.5) / (df + 0.5));
        }
        call.idf = idf;
      }
      const freqs = call.freqScratch;
      for (let row = 0; row < batch.length; row++) {
        if (!isFlatStats) {
          if (!isValidSlot(statsVec, row)) {
            if ((row & 63) === 63 && this.#slice.due()) yield;
            continue;
          }
          out.validity[row >>> 5] = (out.validity[row >>> 5] ?? 0) | (1 << (row & 31));
        }
        const slot = isFlatStats ? row : slotIndex(statsVec, row);
        const start = offsets[slot] ?? 0;
        const end = offsets[slot + 1] ?? 0;
        if (start !== end) {
          if (
            isFlatStats &&
            statsValidity !== null &&
            (((statsValidity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0
          ) {
            if ((row & 63) === 63 && this.#slice.due()) yield;
            continue;
          }
          if (end - start === 1) {
            // Rare fallback when a tight memory grant refused staging growth in #collect.
            const fastLen = this.#documentSync(batch, row, call);
            if (fastLen >= 0) {
              outVals[row] = bm25DocumentScore(freqs, fastLen, stats);
              const mask = call.maskScratch[0] ?? 0;
              if (mask !== 0) {
                let m = mask;
                while (m !== 0) {
                  const lsb = m & -m;
                  freqs[31 - Math.clz32(lsb)] = 0;
                  m ^= lsb;
                }
              }
            } else if (fastLen === -1) {
              const doc = yield* this.#document(batch, row, call);
              if (doc.any) outVals[row] = bm25DocumentScore(doc.frequencies, doc.length, stats);
            }
          } else {
            let pos = start;
            let b = bytes[pos++] ?? 0;
            let docLength = b & 0x7f;
            if (b >= 0x80) {
              let shift = 7;
              do {
                b = bytes[pos++] ?? 0;
                docLength |= (b & 0x7f) << shift;
                shift += 7;
              } while (b >= 0x80);
            }
            b = bytes[pos++] ?? 0;
            let mask = b & 0x7f;
            if (b >= 0x80) {
              let shift = 7;
              do {
                b = bytes[pos++] ?? 0;
                mask |= (b & 0x7f) << shift;
                shift += 7;
              } while (b >= 0x80);
            }
            const normBase = BM25_K1 * (1 - BM25_B + (BM25_B * docLength) / denomAvg);
            let score = 0;
            let m = mask;
            while (m !== 0) {
              const lsb = m & -m;
              const t = 31 - Math.clz32(lsb);
              m ^= lsb;
              b = bytes[pos++] ?? 0;
              let tf = b & 0x7f;
              if (b >= 0x80) {
                let shift = 7;
                do {
                  b = bytes[pos++] ?? 0;
                  tf |= (b & 0x7f) << shift;
                  shift += 7;
                } while (b >= 0x80);
              }
              const termIdf = idf[t] ?? 0;
              if (termIdf !== 0) score += termIdf * ((tf * (BM25_K1 + 1)) / (tf + normBase));
            }
            outVals[row] = score;
          }
        }
        if ((row & 63) === 63 && this.#slice.due()) yield;
      }
    }
  }
  async #emit(batch: Batch): Promise<void> {
    await runSliced(this.#emitRows(batch), this.#slice, () => this.#check());
    this.#check();
    const columns: Vector[] = [
      ...batch.columns.slice(0, this.#inputCount),
      ...this.#outputs.map((out) => out.vector),
    ];
    await pushAndWait(this.downstream, { ...batch, columns });
    this.#check();
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    this.#check();
    this.#pending = this.#track(this.#collect(batch).finally(() => transfer?.release()));
    return "blocked";
  }
  ready(): Promise<void> {
    return this.#pending;
  }
  async finish(): Promise<void> {
    await this.#pending;
    this.#check();
    await this.#sort.finish();
  }
  get profile() {
    return this.#sort.profile;
  }
  get closed(): Promise<void> {
    return this.#closing ?? Promise.all([...this.#jobs, this.#sort.closed]).then(() => undefined);
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.downstream.abort(reason);
    this.#closing = Promise.allSettled([...this.#jobs]).then(async () => {
      this.#sort.abort(reason);
      await this.#sort.closed;
    });
  }
}
