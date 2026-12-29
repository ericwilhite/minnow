/** Numeric/text sort words, prefix extraction, and single gather of each payload column. */
import { layoutOf, type PhysicalType } from "../types.js";
import { allocateData, dataBytes, type FlatVector, type VectorData } from "../vector/vector.js";
import { ColumnStore, TIER_INT128, TIER_INT64, wordsOf } from "./column-store.js";
import { compareRanges, mergeSortJob, type SortColumn } from "./sort-keys.js";
import type { SortDictionary } from "./sort-dictionary.js";
import { frameTransferList } from "./frame-buffers.js";
import {
  SCRATCH_POOL_MAX_BYTES,
  SCRATCH_POOL_MIN_BYTES,
  scratchCapacity,
  type ScratchBufferPool,
} from "./scratch-pool.js";
import { SLICE_ROWS, type Slice, type SlicedJob } from "./slices.js";

type Varlen = Extract<VectorData, { layout: "varlen" }>;
type Decimal = Extract<VectorData, { layout: "decimal" }>;
type Interval = Extract<VectorData, { layout: "interval" }>;
export interface GatherColumn {
  readonly type: PhysicalType;
  readonly chunks: Array<FlatVector | undefined>;
  readonly nullable: boolean;
  /** The homogeneous representation survives retirement of every earlier chunk. */
  readonly wideInt64: boolean;
  readonly decimalTier: number;
  readonly decimalSpecials: boolean;
  readonly floats: Array<Float64Array | undefined>;
  readonly integers: Array<Int32Array | undefined>;
  readonly singles: Array<Float32Array | undefined>;
  readonly booleans: Array<Uint8Array | undefined>;
  readonly wide: Array<Int32Array | undefined>;
  readonly variable: Array<Varlen | undefined>;
  readonly fixed16: Array<Uint8Array | undefined>;
  readonly intervals: Array<Interval | undefined>;
  readonly decimals: Array<Decimal | undefined>;
}

/** Drop every cached view when the store's whole chunk leaves its ownership. */
export function retireGatherChunk(source: GatherColumn, k: number): void {
  for (const cache of [
    source.chunks,
    source.floats,
    source.integers,
    source.singles,
    source.booleans,
    source.wide,
    source.variable,
    source.fixed16,
    source.intervals,
    source.decimals,
  ])
    cache[k] = undefined;
}

/** Cache homogeneous primitive arrays once, outside the row gather loops. */
export function* gatherSource(
  store: ColumnStore,
  c: number,
  slice: Slice,
): SlicedJob<GatherColumn> {
  const type = store.types[c];
  if (!type) throw new TypeError("Missing gather type");
  const layout = layoutOf(type);
  const tier = store.tier(c);
  const source: GatherColumn = {
    type,
    nullable: store.hasNulls(c),
    wideInt64: (layout === "int64" || layout === "interval") && tier === TIER_INT64,
    decimalTier: layout === "decimal" ? tier : 0,
    decimalSpecials: layout === "decimal",
    chunks: [],
    floats: [],
    integers: [],
    singles: [],
    booleans: [],
    wide: [],
    variable: [],
    fixed16: [],
    intervals: [],
    decimals: [],
  };
  for (let k = 0; k < store.chunkCount; k++) {
    const chunk = store.chunk(c, k),
      data = chunk.data;
    source.chunks.push(chunk);
    switch (data.layout) {
      case "f64":
        source.floats.push(data.values);
        break;
      case "i32":
        source.integers.push(data.values);
        break;
      case "f32":
        source.singles.push(data.values);
        break;
      case "bool":
        source.booleans.push(data.values);
        break;
      case "int64":
        if (data.values.repr === "safe") source.floats.push(data.values.values);
        else source.wide.push(wordsOf(data.values.values));
        break;
      case "varlen":
        source.variable.push(data);
        break;
      case "fixed16":
        source.fixed16.push(data.bytes);
        break;
      case "interval":
        source.intervals.push(data);
        break;
      case "decimal":
        source.decimals.push(data);
        break;
    }
    if ((k & 31) === 31 && slice.due()) yield;
  }
  return source;
}

function copyFloats(
  arrays: Array<Float64Array | undefined>,
  ids: Int32Array,
  from: number,
  n: number,
  out: Float64Array,
  shift: number,
  mask: number,
): void {
  for (let i = 0; i < n; i++) {
    const id = ids[from + i] ?? 0;
    out[i] = arrays[id >>> shift]?.[id & mask] ?? 0;
  }
}

export function numericWordCount(type: PhysicalType): number {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "date":
      return 1;
    case "int64":
    case "time":
    case "timestamp":
    case "float32":
    case "float64":
      return 2;
    default:
      return 0;
  }
}

/** Chunk-sized calls are synchronous; the caller checks the shared clock between them. */
function encodeChunk(
  chunk: FlatVector,
  header: Uint32Array | null,
  high: Uint32Array | null,
  low: Uint32Array,
  at: number,
  key: SortColumn,
  floating: Float64Array,
  floatingWords: Uint32Array,
): void {
  const data = chunk.data;
  const bits = chunk.validity;
  const flip = key.direction === "desc" ? 0xffff_ffff : 0;
  for (let i = 0; i < chunk.length; i++) {
    const out = at + i;
    if (bits !== null && ((bits[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
      if (header !== null) header[out] = key.nulls === "first" ? 0 : 2;
      continue;
    }
    if (header !== null) header[out] = 1;
    let h = 0;
    let l: number;
    switch (data.layout) {
      case "bool":
        l = data.values[i] === 1 ? 1 : 0;
        break;
      case "i32":
        l = ((data.values[i] ?? 0) ^ 0x8000_0000) >>> 0;
        break;
      case "int64": {
        const values = data.values;
        if (values.repr === "safe") {
          const value = values.values[i] ?? 0;
          const upper = Math.floor(value / 4_294_967_296);
          h = ((upper >>> 0) ^ 0x8000_0000) >>> 0;
          l = (value - upper * 4_294_967_296) >>> 0;
        } else {
          const words = wordsOf(values.values);
          h = ((words[2 * i + 1] ?? 0) ^ 0x8000_0000) >>> 0;
          l = (words[2 * i] ?? 0) >>> 0;
        }
        break;
      }
      case "f32":
      case "f64": {
        const value = data.values[i] ?? 0;
        floating[0] = value !== value ? NaN : value === 0 ? 0 : value;
        h = floatingWords[1] ?? 0;
        l = floatingWords[0] ?? 0;
        if (h >= 0x8000_0000) {
          h = ~h >>> 0;
          l = ~l >>> 0;
        } else h = (h | 0x8000_0000) >>> 0;
        break;
      }
      default:
        throw new TypeError("Non-numeric columnar sort key");
    }
    if (high !== null) high[out] = (h ^ flip) >>> 0;
    low[out] = (l ^ flip) >>> 0;
  }
}

export function* encodeNumericColumns(
  store: ColumnStore,
  keys: readonly SortColumn[],
  columns: readonly Uint32Array[],
  floating: Float64Array,
  floatingWords: Uint32Array,
  slice: Slice,
): SlicedJob<void> {
  let word = 0;
  for (const key of keys) {
    const type = store.types[key.column];
    if (type === undefined) throw new TypeError("Missing sort key type");
    const header = store.hasNulls(key.column) ? (columns[word++] ?? null) : null;
    const high = numericWordCount(type) === 2 ? (columns[word++] ?? null) : null;
    const low = columns[word++];
    if (low === undefined) throw new TypeError("Missing numeric key words");
    for (let k = 0; k < store.chunkCount; k++) {
      encodeChunk(
        store.chunk(key.column, k),
        header,
        high,
        low,
        k * store.chunkRows,
        key,
        floating,
        floatingWords,
      );
      if (slice.due()) yield;
    }
  }
}

export function varlenGatherBytes(
  source: GatherColumn,
  ids: Int32Array,
  from: number,
  n: number,
  shift: number,
  mask: number,
): number {
  let bytes = 0;
  for (let i = from; i < from + n; i++) {
    const id = ids[i] ?? 0;
    const data = source.variable[id >>> shift];
    if (!data) throw new TypeError("Missing varlen chunk");
    const slot = id & mask;
    bytes += (data.offsets[slot + 1] ?? 0) - (data.offsets[slot] ?? 0);
  }
  return bytes;
}

export function gatherVarlenAllocBytes(varlen: number, pool: ScratchBufferPool | null): number {
  if (pool === null || varlen < SCRATCH_POOL_MIN_BYTES || varlen > SCRATCH_POOL_MAX_BYTES)
    return varlen;
  return Math.min(SCRATCH_POOL_MAX_BYTES, scratchCapacity(varlen));
}

export function gatherBytes(
  source: GatherColumn,
  n: number,
  varlen: number,
  pool: ScratchBufferPool | null = null,
): number {
  const layout = layoutOf(source.type);
  const allocVarlen = layout === "varlen" ? gatherVarlenAllocBytes(varlen, pool) : varlen;
  const decimalExtra =
    layout === "decimal"
      ? (source.decimalSpecials ? n : 0) + (source.decimalTier === TIER_INT128 ? 8 * n : 0)
      : 0;
  return (
    dataBytes(source.type, n, allocVarlen) +
    decimalExtra +
    (source.nullable ? 4 * Math.ceil(n / 32) : 0)
  );
}

function allocPooledData(
  source: GatherColumn,
  n: number,
  varlen: number,
  pool: ScratchBufferPool,
): VectorData {
  const layout = layoutOf(source.type);
  const takeU8 = (len: number, zero = false): Uint8Array => {
    const b = pool.takeExact(len);
    if (b === null) return new Uint8Array(len);
    const a = new Uint8Array(b);
    if (zero) a.fill(0);
    return a;
  };
  const takeI32 = (len: number): Int32Array => {
    const b = pool.takeExact(len * 4);
    return b === null ? new Int32Array(len) : new Int32Array(b);
  };
  const takeF64 = (len: number): Float64Array => {
    const b = pool.takeExact(len * 8);
    return b === null ? new Float64Array(len) : new Float64Array(b);
  };
  const takeBigI64 = (len: number): BigInt64Array => {
    const b = pool.takeExact(len * 8);
    return b === null ? new BigInt64Array(len) : new BigInt64Array(b);
  };
  switch (layout) {
    case "bool":
      return { layout: "bool", values: takeU8(n) };
    case "i32":
      return { layout: "i32", values: takeI32(n) };
    case "f32": {
      const b = pool.takeExact(n * 4);
      return { layout: "f32", values: b === null ? new Float32Array(n) : new Float32Array(b) };
    }
    case "f64":
      return { layout: "f64", values: takeF64(n) };
    case "int64":
      return source.wideInt64
        ? { layout: "int64", values: { repr: "int64", values: takeBigI64(n) } }
        : { layout: "int64", values: { repr: "safe", values: takeF64(n) } };
    case "varlen": {
      const offsets = takeI32(n + 1);
      offsets[0] = 0;
      return {
        layout: "varlen",
        bytes: takeU8(gatherVarlenAllocBytes(varlen, pool)),
        offsets,
      };
    }
    case "fixed16":
      return { layout: "fixed16", bytes: takeU8(n * 16) };
    case "interval":
      return {
        layout: "interval",
        months: takeI32(n),
        days: takeI32(n),
        micros: source.wideInt64
          ? { repr: "int64", values: takeBigI64(n) }
          : { repr: "safe", values: takeF64(n) },
      };
    case "decimal": {
      const declared = source.type.kind === "decimal" ? source.type.scale : null;
      const scalesBuf = declared === null ? pool.takeExact(n * 2) : null;
      const scales =
        declared === null
          ? scalesBuf === null
            ? new Uint16Array(n)
            : new Uint16Array(scalesBuf)
          : null;
      let coefficients: Extract<VectorData, { layout: "decimal" }>["coefficients"];
      if (source.decimalTier === TIER_INT128) {
        const b = pool.takeExact(n * 16);
        coefficients = {
          repr: "int128",
          limbs: b === null ? new Uint32Array(n * 4) : new Uint32Array(b),
        };
      } else if (source.decimalTier === TIER_INT64) {
        coefficients = { repr: "int64", values: takeBigI64(n) };
      } else {
        coefficients = { repr: "safe", values: takeF64(n) };
      }
      return {
        layout: "decimal",
        scale: declared === null ? null : Math.max(0, declared),
        scales,
        coefficients,
        specials: source.decimalSpecials ? takeU8(n, true) : null,
      };
    }
  }
}

/** Each output is a dedicated exact-length buffer; payload values never pass through keys. */
export function gatherColumn(
  source: GatherColumn,
  ids: Int32Array,
  from: number,
  n: number,
  shift: number,
  mask: number,
  varlen: number,
  pool: ScratchBufferPool | null = null,
): FlatVector {
  const chunks = source.chunks;
  const layout = layoutOf(source.type);
  let data: VectorData;
  if (pool !== null) data = allocPooledData(source, n, varlen, pool);
  else if (layout === "int64" && source.wideInt64)
    data = { layout: "int64", values: { repr: "int64", values: new BigInt64Array(n) } };
  else if (layout === "interval" && source.wideInt64)
    data = {
      layout: "interval",
      months: new Int32Array(n),
      days: new Int32Array(n),
      micros: { repr: "int64", values: new BigInt64Array(n) },
    };
  else if (layout === "decimal") {
    const declared = source.type.kind === "decimal" ? source.type.scale : null;
    const coefficients =
      source.decimalTier === TIER_INT128
        ? ({ repr: "int128", limbs: new Uint32Array(n * 4) } as const)
        : source.decimalTier === TIER_INT64
          ? ({ repr: "int64", values: new BigInt64Array(n) } as const)
          : ({ repr: "safe", values: new Float64Array(n) } as const);
    data = {
      layout: "decimal",
      scale: declared === null ? null : Math.max(0, declared),
      scales: declared === null ? new Uint16Array(n) : null,
      coefficients,
      specials: source.decimalSpecials ? new Uint8Array(n) : null,
    };
  } else data = allocateData(source.type, n, varlen);
  const validity = source.nullable ? new Uint32Array(Math.ceil(n / 32)).fill(0xffff_ffff) : null;
  if (validity !== null)
    for (let i = 0; i < n; i++) {
      const id = ids[from + i] ?? 0;
      const bits = chunks[id >>> shift]?.validity;
      if (bits != null && ((bits[(id & mask) >>> 5] ?? 0) & (1 << (id & 31))) === 0)
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
    }
  switch (data.layout) {
    case "f64":
    case "int64": {
      if (data.layout === "int64" && data.values.repr === "int64") {
        const out = wordsOf(data.values.values);
        for (let i = 0; i < n; i++) {
          const id = ids[from + i] ?? 0;
          const words = source.wide[id >>> shift],
            slot = (id & mask) * 2;
          out[i * 2] = words?.[slot] ?? 0;
          out[i * 2 + 1] = words?.[slot + 1] ?? 0;
        }
      } else {
        const out = data.layout === "f64" ? data.values : (data.values.values as Float64Array);
        copyFloats(source.floats, ids, from, n, out, shift, mask);
      }
      break;
    }
    case "i32":
      for (let i = 0; i < n; i++) {
        const id = ids[from + i] ?? 0;
        data.values[i] = source.integers[id >>> shift]?.[id & mask] ?? 0;
      }
      break;
    case "f32":
      for (let i = 0; i < n; i++) {
        const id = ids[from + i] ?? 0;
        data.values[i] = source.singles[id >>> shift]?.[id & mask] ?? 0;
      }
      break;
    case "bool":
      for (let i = 0; i < n; i++) {
        const id = ids[from + i] ?? 0;
        data.values[i] = source.booleans[id >>> shift]?.[id & mask] ?? 0;
      }
      break;
    case "varlen": {
      const outBytes = data.bytes;
      const outOffsets = data.offsets;
      const variable = source.variable;
      let at = 0;
      for (let i = 0; i < n; i++) {
        const id = ids[from + i] ?? 0,
          input = variable[id >>> shift],
          slot = id & mask;
        if (!input) throw new TypeError("Missing varlen gather");
        const start = input.offsets[slot] ?? 0,
          end = input.offsets[slot + 1] ?? 0,
          srcBytes = input.bytes,
          len = end - start;
        if (len <= 4096) {
          for (let b = start; b < end; b++) outBytes[at++] = srcBytes[b] ?? 0;
        } else {
          outBytes.set(srcBytes.subarray(start, end), at);
          at += len;
        }
        outOffsets[i + 1] = at;
      }
      break;
    }
    case "fixed16": {
      const outBytes = data.bytes;
      const fixed = source.fixed16;
      for (let i = 0; i < n; i++) {
        const id = ids[from + i] ?? 0;
        const src = fixed[id >>> shift];
        if (src === undefined) continue;
        const s = (id & mask) * 16;
        const d = i * 16;
        for (let b = 0; b < 16; b++) outBytes[d + b] = src[s + b] ?? 0;
      }
      break;
    }
    case "interval": {
      const outMonths = data.months;
      const outDays = data.days;
      const intervals = source.intervals;
      if (data.micros.repr === "safe") {
        const outMicros = data.micros.values;
        for (let i = 0; i < n; i++) {
          const id = ids[from + i] ?? 0;
          const src = intervals[id >>> shift];
          if (src === undefined) continue;
          const slot = id & mask;
          outMonths[i] = src.months[slot] ?? 0;
          outDays[i] = src.days[slot] ?? 0;
          outMicros[i] =
            src.micros.repr === "safe"
              ? (src.micros.values[slot] ?? 0)
              : Number(src.micros.values[slot] ?? 0n);
        }
      } else {
        const outWords = wordsOf(data.micros.values);
        for (let i = 0; i < n; i++) {
          const id = ids[from + i] ?? 0;
          const src = intervals[id >>> shift];
          if (src === undefined) continue;
          const slot = id & mask;
          outMonths[i] = src.months[slot] ?? 0;
          outDays[i] = src.days[slot] ?? 0;
          if (src.micros.repr === "int64") {
            const srcWords = wordsOf(src.micros.values);
            outWords[i * 2] = srcWords[slot * 2] ?? 0;
            outWords[i * 2 + 1] = srcWords[slot * 2 + 1] ?? 0;
          }
        }
      }
      break;
    }
    case "decimal": {
      const decimals = source.decimals;
      const outScales = data.scales;
      const outSpecials = data.specials;
      const dstC = data.coefficients;
      if (dstC.repr === "safe") {
        const dstV = dstC.values;
        for (let i = 0; i < n; i++) {
          const id = ids[from + i] ?? 0;
          const src = decimals[id >>> shift];
          if (src === undefined) continue;
          const slot = id & mask;
          if (src.coefficients.repr === "safe") dstV[i] = src.coefficients.values[slot] ?? 0;
          if (outScales !== null) outScales[i] = src.scales?.[slot] ?? src.scale ?? 0;
          if (outSpecials !== null) outSpecials[i] = src.specials?.[slot] ?? 0;
        }
      } else if (dstC.repr === "int64") {
        const dstW = wordsOf(dstC.values);
        for (let i = 0; i < n; i++) {
          const id = ids[from + i] ?? 0;
          const src = decimals[id >>> shift];
          if (src === undefined) continue;
          const slot = id & mask;
          if (src.coefficients.repr === "int64") {
            const srcW = wordsOf(src.coefficients.values);
            dstW[i * 2] = srcW[slot * 2] ?? 0;
            dstW[i * 2 + 1] = srcW[slot * 2 + 1] ?? 0;
          }
          if (outScales !== null) outScales[i] = src.scales?.[slot] ?? src.scale ?? 0;
          if (outSpecials !== null) outSpecials[i] = src.specials?.[slot] ?? 0;
        }
      } else if (dstC.repr === "int128") {
        const dstL = dstC.limbs;
        for (let i = 0; i < n; i++) {
          const id = ids[from + i] ?? 0;
          const src = decimals[id >>> shift];
          if (src === undefined) continue;
          const slot = id & mask;
          if (src.coefficients.repr === "int128") {
            const srcL = src.coefficients.limbs;
            const s = slot * 4;
            const d = i * 4;
            dstL[d] = srcL[s] ?? 0;
            dstL[d + 1] = srcL[s + 1] ?? 0;
            dstL[d + 2] = srcL[s + 2] ?? 0;
            dstL[d + 3] = srcL[s + 3] ?? 0;
          }
          if (outScales !== null) outScales[i] = src.scales?.[slot] ?? src.scale ?? 0;
          if (outSpecials !== null) outSpecials[i] = src.specials?.[slot] ?? 0;
        }
      }
      break;
    }
  }
  return { form: "flat", type: source.type, length: n, validity, data };
}

/** A whole unchanged chunk can move; subranges/padded arenas remain a gather. The caller has
 * already proved a permutation, so no emitted source row is used by another output frame. */
export function moveGatherColumn(
  source: GatherColumn,
  ids: Int32Array,
  from: number,
  n: number,
  shift: number,
  mask: number,
): FlatVector | null {
  const first = ids[from] ?? -1;
  if (first < 0 || (first & mask) !== 0) return null;
  const chunk = source.chunks[first >>> shift];
  if (chunk?.length !== n) return null;
  for (let i = 1; i < n; i++) if (ids[from + i] !== first + i) return null;
  const data = chunk.data;
  if (data.layout === "varlen") {
    if (data.offsets.length !== n + 1 || data.bytes.length !== data.offsets[n]) return null;
  } else if (data.layout === "int64") {
    if (data.values.values.length !== n) return null;
  } else if (
    data.layout === "bool" ||
    data.layout === "i32" ||
    data.layout === "f32" ||
    data.layout === "f64"
  ) {
    if (data.values.length !== n) return null;
  } else return null;
  if (chunk.validity !== null && chunk.validity.length !== Math.ceil(n / 32)) return null;
  try {
    frameTransferList({ rowCount: n, columns: [chunk], dictionaries: [] });
  } catch {
    return null;
  }
  return chunk;
}

/** Rank a SortDictionary's unique byte entries once in O(D log D) into dense uint32 ranks. */
export function* rankDictionary(
  dictionary: SortDictionary,
  direction: "asc" | "desc",
  order: Int32Array,
  temp: Int32Array,
  ranks: Uint32Array,
  slice: Slice,
): SlicedJob<void> {
  const vec = dictionary.vector();
  const data = vec.data;
  if (data.layout !== "varlen") throw new TypeError("Expected varlen sort dictionary");
  const d = vec.length;
  for (let i = 0; i < d; i++) order[i] = i;
  if (d > 1) {
    const bytes = data.bytes;
    const offsets = data.offsets;
    if (d <= 2_048) {
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      const run = 16;
      for (let lo = 0; lo < d; lo += run) {
        const hi = lo + run < d ? lo + run : d;
        for (let i = lo + 1; i < hi; i++) {
          const v = order[i] as number;
          const vs = offsets[v] as number;
          const ve = offsets[v + 1] as number;
          let j = i - 1;
          for (; j >= lo; j--) {
            const cur = order[j] as number;
            if (
              compareRanges(
                bytes,
                offsets[cur] as number,
                offsets[cur + 1] as number,
                bytes,
                vs,
                ve,
              ) <= 0
            )
              break;
            order[j + 1] = cur;
          }
          order[j + 1] = v;
        }
      }
      if (d > run) {
        let from: Int32Array = order;
        let to: Int32Array = temp.subarray(0, d);
        for (let width = run; width < d; width *= 2) {
          for (let lo = 0; lo < d; lo += 2 * width) {
            const mid = lo + width < d ? lo + width : d;
            const hi = lo + 2 * width < d ? lo + 2 * width : d;
            let i = lo;
            let j = mid;
            let k = lo;
            while (i < mid && j < hi) {
              const a = from[i] as number;
              const b = from[j] as number;
              if (
                compareRanges(
                  bytes,
                  offsets[a] as number,
                  offsets[a + 1] as number,
                  bytes,
                  offsets[b] as number,
                  offsets[b + 1] as number,
                ) <= 0
              ) {
                to[k++] = a;
                i++;
              } else {
                to[k++] = b;
                j++;
              }
            }
            while (i < mid) to[k++] = from[i++] as number;
            while (j < hi) to[k++] = from[j++] as number;
          }
          const swap = from;
          from = to;
          to = swap;
          if (slice.due()) yield;
        }
        if (from !== order) order.set(from);
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    } else {
      yield* mergeSortJob(
        order,
        temp,
        (a, b) =>
          compareRanges(
            bytes,
            offsets[a] ?? 0,
            offsets[a + 1] ?? 0,
            bytes,
            offsets[b] ?? 0,
            offsets[b + 1] ?? 0,
          ),
        slice,
      );
    }
  }
  if (direction === "desc") {
    for (let r = 0; r < d; r++) ranks[order[r] ?? 0] = d - 1 - r;
  } else {
    for (let r = 0; r < d; r++) ranks[order[r] ?? 0] = r;
  }
}

/** Encodes a dictionary-ranked text key column into optional null header + 1 uint32 rank word. */
export function* encodeDictionaryKey(
  store: ColumnStore,
  key: SortColumn,
  ranks: Uint32Array,
  header: Uint32Array | null,
  low: Uint32Array,
  slice: Slice,
): SlicedJob<void> {
  const nullHeader = key.nulls === "first" ? 0 : 2;
  for (let k = 0; k < store.chunkCount; k++) {
    const chunk = store.chunk(key.column, k);
    if (chunk.data.layout !== "i32") throw new TypeError("Expected dictionary code chunk");
    const codes = chunk.data.values;
    const bits = chunk.validity;
    const base = k * store.chunkRows;
    const len = chunk.length;
    if (bits === null) {
      if (header !== null) header.fill(1, base, base + len);
      for (let i = 0; i < len; i++) low[base + i] = ranks[codes[i] ?? 0] ?? 0;
    } else {
      for (let i = 0; i < len; i++) {
        if ((((bits[i >>> 5] ?? 0) >>> (i & 31)) & 1) === 0) {
          if (header !== null) header[base + i] = nullHeader;
          low[base + i] = 0;
        } else {
          if (header !== null) header[base + i] = 1;
          low[base + i] = ranks[codes[i] ?? 0] ?? 0;
        }
      }
    }
    if (slice.due()) yield;
  }
}

function lcpChunk(
  refBytes: Uint8Array,
  refStart: number,
  lcp: number,
  data: Varlen,
  validity: Uint32Array | null,
  len: number,
): number {
  const bytes = data.bytes;
  const offsets = data.offsets;
  if (validity === null) {
    for (let i = 0; i < len && lcp > 0; i++) {
      const s = offsets[i] ?? 0;
      const slen = (offsets[i + 1] ?? 0) - s;
      if (slen < lcp) lcp = slen;
      let p = 0;
      while (p < lcp && bytes[s + p] === refBytes[refStart + p]) p++;
      lcp = p;
    }
  } else {
    for (let i = 0; i < len && lcp > 0; i++) {
      if ((((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1) === 0) continue;
      const s = offsets[i] ?? 0;
      const slen = (offsets[i + 1] ?? 0) - s;
      if (slen < lcp) lcp = slen;
      let p = 0;
      while (p < lcp && bytes[s + p] === refBytes[refStart + p]) p++;
      lcp = p;
    }
  }
  return lcp;
}

/** Exact longest common byte prefix across all non-null rows of a varlen column (O(1) fast-out). */
export function* computeCommonPrefix(source: GatherColumn, slice: Slice): SlicedJob<number> {
  const chunks = source.chunks;
  const variable = source.variable;
  let refBytes: Uint8Array | null = null;
  let refStart = 0;
  let lcp = 0;
  for (let k = 0; k < chunks.length; k++) {
    const chunk = chunks[k];
    const data = variable[k];
    if (!chunk || !data) continue;
    const validity = chunk.validity;
    if (refBytes === null) {
      let first = -1;
      if (validity === null) {
        if (chunk.length > 0) first = 0;
      } else {
        for (let i = 0; i < chunk.length; i++) {
          if ((((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1) !== 0) {
            first = i;
            break;
          }
        }
      }
      if (first < 0) continue;
      refBytes = data.bytes;
      refStart = data.offsets[first] ?? 0;
      lcp = (data.offsets[first + 1] ?? 0) - refStart;
      if (lcp === 0) return 0;
      // Fast O(1) check against the last row of the last chunk when non-nullable.
      if (!source.nullable && chunks.length > 0) {
        const lastK = chunks.length - 1;
        const lastData = variable[lastK];
        const lastLen = chunks[lastK]?.length ?? 0;
        if (lastData && lastLen > 0) {
          const ls = lastData.offsets[lastLen - 1] ?? 0;
          const le = lastData.offsets[lastLen] ?? 0;
          if (le === ls || lastData.bytes[ls] !== refBytes[refStart]) return 0;
        }
      }
    }
    lcp = lcpChunk(refBytes, refStart, lcp, data, validity, chunk.length);
    if (lcp === 0) return 0;
    if (slice.due()) yield;
  }
  return lcp;
}

/** Partitions rows `0 .. n` into NULL and non-NULL row ids for a nullable key column. */
export function* partitionNulls(
  source: GatherColumn,
  n: number,
  nullsFirst: boolean,
  ids: Int32Array,
  nonNullIds: Int32Array,
  slice: Slice,
): SlicedJob<{ nullStart: number; nullCount: number; nonNullStart: number; nonNullCount: number }> {
  const chunks = source.chunks;
  let nullCount = 0;
  let nonNullCount = 0;
  let base = 0;
  // First pass counts nulls so we can place nulls directly in their final slice of `ids`.
  for (const chunk of chunks) {
    if (!chunk) continue;
    const bits = chunk.validity;
    const len = chunk.length;
    if (bits === null) {
      nonNullCount += len;
    } else {
      for (let i = 0; i < len; i++) {
        if ((((bits[i >>> 5] ?? 0) >>> (i & 31)) & 1) === 0) nullCount++;
        else nonNullCount++;
      }
    }
    base += len;
    if (slice.due()) yield;
  }
  const nullStart = nullsFirst ? 0 : nonNullCount;
  const nonNullStart = nullsFirst ? nullCount : 0;
  let ni = nullStart;
  let vi = 0;
  base = 0;
  for (const chunk of chunks) {
    if (!chunk) continue;
    const bits = chunk.validity;
    const len = chunk.length;
    if (bits === null) {
      for (let i = 0; i < len; i++) nonNullIds[vi++] = base + i;
    } else {
      for (let i = 0; i < len; i++) {
        if ((((bits[i >>> 5] ?? 0) >>> (i & 31)) & 1) === 0) ids[ni++] = base + i;
        else nonNullIds[vi++] = base + i;
      }
    }
    base += len;
    if (slice.due()) yield;
  }
  if (base !== n) throw new RangeError("Columnar null partition row mismatch");
  return { nullStart, nullCount, nonNullStart, nonNullCount };
}

function fillTextTuplesChunk(
  data: Varlen,
  baseRow: number,
  len: number,
  lcp: number,
  flip: number,
  tuples: Uint32Array,
): void {
  const bytes = data.bytes;
  const offsets = data.offsets;
  for (let i = 0; i < len; i++) {
    const row = baseRow + i;
    const start = (offsets[i] ?? 0) + lcp;
    const end = offsets[i + 1] ?? 0;
    const rem = end - start;
    let w0: number, w1: number, w2: number;
    if (rem >= 12) {
      w0 =
        (((bytes[start] ?? 0) << 24) |
          ((bytes[start + 1] ?? 0) << 16) |
          ((bytes[start + 2] ?? 0) << 8) |
          (bytes[start + 3] ?? 0)) ^
        flip;
      w1 =
        (((bytes[start + 4] ?? 0) << 24) |
          ((bytes[start + 5] ?? 0) << 16) |
          ((bytes[start + 6] ?? 0) << 8) |
          (bytes[start + 7] ?? 0)) ^
        flip;
      w2 =
        (((bytes[start + 8] ?? 0) << 24) |
          ((bytes[start + 9] ?? 0) << 16) |
          ((bytes[start + 10] ?? 0) << 8) |
          (bytes[start + 11] ?? 0)) ^
        flip;
    } else {
      const b = (off: number) => (off < rem ? (bytes[start + off] ?? 0) : 0);
      w0 = ((b(0) << 24) | (b(1) << 16) | (b(2) << 8) | b(3)) ^ flip;
      w1 = ((b(4) << 24) | (b(5) << 16) | (b(6) << 8) | b(7)) ^ flip;
      w2 = ((b(8) << 24) | (b(9) << 16) | (b(10) << 8) | b(11)) ^ flip;
    }
    const at = row * 4;
    tuples[at] = w0 >>> 0;
    tuples[at + 1] = w1 >>> 0;
    tuples[at + 2] = w2 >>> 0;
    tuples[at + 3] = row;
  }
}

function fillTextTuplesIndexed(
  variable: ReadonlyArray<Varlen | undefined>,
  rowIds: Int32Array,
  from: number,
  to: number,
  lcp: number,
  flip: number,
  shift: number,
  mask: number,
  tuples: Uint32Array,
): void {
  for (let i = from; i < to; i++) {
    const row = rowIds[i] ?? 0;
    const data = variable[row >>> shift];
    if (data === undefined) continue;
    const slot = row & mask;
    const bytes = data.bytes;
    const start = (data.offsets[slot] ?? 0) + lcp;
    const end = data.offsets[slot + 1] ?? 0;
    const rem = end - start;
    let w0: number, w1: number, w2: number;
    if (rem >= 12) {
      w0 =
        (((bytes[start] ?? 0) << 24) |
          ((bytes[start + 1] ?? 0) << 16) |
          ((bytes[start + 2] ?? 0) << 8) |
          (bytes[start + 3] ?? 0)) ^
        flip;
      w1 =
        (((bytes[start + 4] ?? 0) << 24) |
          ((bytes[start + 5] ?? 0) << 16) |
          ((bytes[start + 6] ?? 0) << 8) |
          (bytes[start + 7] ?? 0)) ^
        flip;
      w2 =
        (((bytes[start + 8] ?? 0) << 24) |
          ((bytes[start + 9] ?? 0) << 16) |
          ((bytes[start + 10] ?? 0) << 8) |
          (bytes[start + 11] ?? 0)) ^
        flip;
    } else {
      const b = (off: number) => (off < rem ? (bytes[start + off] ?? 0) : 0);
      w0 = ((b(0) << 24) | (b(1) << 16) | (b(2) << 8) | b(3)) ^ flip;
      w1 = ((b(4) << 24) | (b(5) << 16) | (b(6) << 8) | b(7)) ^ flip;
      w2 = ((b(8) << 24) | (b(9) << 16) | (b(10) << 8) | b(11)) ^ flip;
    }
    const at = i * 4;
    tuples[at] = w0 >>> 0;
    tuples[at + 1] = w1 >>> 0;
    tuples[at + 2] = w2 >>> 0;
    tuples[at + 3] = row;
  }
}

/** Extracts 4-word tuples `[w0, w1, w2, rowId]` (12 big-endian bytes starting at `lcp`). */
export function* extractTextTuples(
  source: GatherColumn,
  rowIds: Int32Array | null,
  m: number,
  lcp: number,
  desc: boolean,
  shift: number,
  mask: number,
  tuples: Uint32Array,
  slice: Slice,
): SlicedJob<void> {
  const flip = desc ? 0xffff_ffff : 0;
  if (rowIds === null) {
    let base = 0;
    for (let k = 0; k < source.chunks.length; k++) {
      const chunk = source.chunks[k];
      const data = source.variable[k];
      if (!chunk || !data) continue;
      fillTextTuplesChunk(data, base, chunk.length, lcp, flip, tuples);
      base += chunk.length;
      if (slice.due()) yield;
    }
  } else {
    for (let at = 0; at < m; at += SLICE_ROWS) {
      fillTextTuplesIndexed(
        source.variable,
        rowIds,
        at,
        Math.min(m, at + SLICE_ROWS),
        lcp,
        flip,
        shift,
        mask,
        tuples,
      );
      if (slice.due()) yield;
    }
  }
}

/** Direct multi-key row comparator over cached GatherColumn arrays (no per-call allocations). */
export function compareColumnarRow(
  columns: readonly GatherColumn[],
  dictionaries: ReadonlyArray<SortDictionary | null>,
  keys: readonly SortColumn[],
  startKey: number,
  key0Lcp: number,
  a: number,
  b: number,
  shift: number,
  mask: number,
): number {
  const ca = a >>> shift,
    sa = a & mask;
  const cb = b >>> shift,
    sb = b & mask;
  for (let k = startKey; k < keys.length; k++) {
    const key = keys[k];
    if (key === undefined) continue;
    const col = columns[key.column];
    if (col === undefined) continue;
    if (col.nullable) {
      const ba = col.chunks[ca]?.validity;
      const bb = col.chunks[cb]?.validity;
      const na = ba != null && (((ba[sa >>> 5] ?? 0) >>> (sa & 31)) & 1) === 0;
      const nb = bb != null && (((bb[sb >>> 5] ?? 0) >>> (sb & 31)) & 1) === 0;
      if (na || nb) {
        if (na && nb) continue;
        return na === (key.nulls === "first") ? -1 : 1;
      }
    }
    let order = 0;
    const dict = dictionaries[key.column];
    if (dict !== null && dict !== undefined) {
      const codeA = col.integers[ca]?.[sa] ?? 0;
      const codeB = col.integers[cb]?.[sb] ?? 0;
      if (codeA !== codeB) {
        const ddata = dict.vector().data as Varlen;
        order = compareRanges(
          ddata.bytes,
          ddata.offsets[codeA] ?? 0,
          ddata.offsets[codeA + 1] ?? 0,
          ddata.bytes,
          ddata.offsets[codeB] ?? 0,
          ddata.offsets[codeB + 1] ?? 0,
        );
      }
    } else {
      const layout = layoutOf(col.type);
      switch (layout) {
        case "varlen": {
          const da = col.variable[ca];
          const db = col.variable[cb];
          if (da === undefined || db === undefined) break;
          let aStart = da.offsets[sa] ?? 0;
          const aEnd = da.offsets[sa + 1] ?? 0;
          let bStart = db.offsets[sb] ?? 0;
          const bEnd = db.offsets[sb + 1] ?? 0;
          if (k === 0 && key0Lcp >= 0) {
            const skip =
              aEnd - aStart > key0Lcp + 12 && bEnd - bStart > key0Lcp + 12 ? key0Lcp + 12 : key0Lcp;
            aStart += skip;
            bStart += skip;
          }
          order = compareRanges(da.bytes, aStart, aEnd, db.bytes, bStart, bEnd);
          break;
        }
        case "int64": {
          if (col.wideInt64) {
            const wa = col.wide[ca];
            const wb = col.wide[cb];
            if (wa === undefined || wb === undefined) break;
            const ha = wa[sa * 2 + 1] ?? 0,
              hb = wb[sb * 2 + 1] ?? 0;
            if (ha !== hb) order = ha < hb ? -1 : 1;
            else {
              const la = (wa[sa * 2] ?? 0) >>> 0,
                lb = (wb[sb * 2] ?? 0) >>> 0;
              if (la !== lb) order = la < lb ? -1 : 1;
            }
          } else {
            const x = col.floats[ca]?.[sa] ?? 0,
              y = col.floats[cb]?.[sb] ?? 0;
            if (x !== y) order = x < y ? -1 : 1;
          }
          break;
        }
        case "f64": {
          const x = col.floats[ca]?.[sa] ?? 0,
            y = col.floats[cb]?.[sb] ?? 0;
          if (x !== x) order = y !== y ? 0 : 1;
          else if (y !== y) order = -1;
          else if (x !== y) order = x < y ? -1 : 1;
          break;
        }
        case "f32": {
          const x = col.singles[ca]?.[sa] ?? 0,
            y = col.singles[cb]?.[sb] ?? 0;
          if (x !== x) order = y !== y ? 0 : 1;
          else if (y !== y) order = -1;
          else if (x !== y) order = x < y ? -1 : 1;
          break;
        }
        case "i32": {
          const x = col.integers[ca]?.[sa] ?? 0,
            y = col.integers[cb]?.[sb] ?? 0;
          if (x !== y) order = x < y ? -1 : 1;
          break;
        }
        case "bool": {
          const x = col.booleans[ca]?.[sa] ?? 0,
            y = col.booleans[cb]?.[sb] ?? 0;
          if (x !== y) order = x < y ? -1 : 1;
          break;
        }
      }
    }
    if (order !== 0) return key.direction === "desc" ? -order : order;
  }
  return 0;
}
