/** Bounded memory reads fill caller-owned buffers. No output allocation or implicit widening. */
import type { MemoryOutputLayout, MemoryOutputNeed } from "../access/snapshot.js";
import type { PhysicalType } from "../types.js";
import { layoutOf } from "../types.js";
import { int128At, setInt128, INT128_MIN, INT128_MAX } from "../vector/int128.js";
import type { FlatVector, Int64Values, VectorData } from "../vector/vector.js";

/** Publication-independent output tier: physical page encodings never require a wider tier. */
export function memoryOutputLayout(type: PhysicalType): MemoryOutputLayout {
  const layout = layoutOf(type);
  return {
    layout,
    validity: true,
    integer:
      layout === "decimal"
        ? "int128"
        : layout === "int64" || layout === "interval"
          ? "int64"
          : null,
    scales: layout === "decimal",
    scale: null,
    specials: layout === "decimal",
  };
}

export function memoryOutputBytes(
  shape: MemoryOutputLayout,
  rows: number,
  varlenBytes: number,
): number {
  let bytes = rows * 4 + (shape.validity ? Math.ceil(rows / 32) * 4 : 0); // codes + validity
  switch (shape.layout) {
    case "bool":
      bytes += rows;
      break;
    case "i32":
    case "f32":
      bytes += rows * 4;
      break;
    case "f64":
    case "int64":
      bytes += rows * 8;
      break;
    case "fixed16":
    case "interval":
      bytes += rows * 16;
      break;
    case "varlen":
      bytes += (rows + 1) * 4 + varlenBytes;
      break;
    case "decimal":
      bytes +=
        rows *
        ((shape.integer === "int128" ? 16 : 8) + (shape.scales ? 2 : 0) + (shape.specials ? 1 : 0));
      break;
  }
  return bytes;
}

function integerAt(data: Int64Values, row: number): bigint {
  return data.repr === "safe" ? BigInt(data.values[row] ?? 0) : (data.values[row] ?? 0n);
}
function integerFits(data: Int64Values, value: bigint, row: number): boolean {
  return (
    row < data.values.length &&
    (data.repr === "int64"
      ? value >= -(2n ** 63n) && value < 2n ** 63n
      : Number.isSafeInteger(Number(value)))
  );
}
function putInteger(data: Int64Values, value: bigint, row: number): void {
  if (data.repr === "int64") data.values[row] = value;
  else data.values[row] = Number(value);
}
export function memoryValid(vector: FlatVector, row: number): boolean {
  return vector.validity === null || (((vector.validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;
}
export function memoryValueBytes(vector: FlatVector, row: number): number {
  return memoryValid(vector, row) && vector.data.layout === "varlen"
    ? (vector.data.offsets[row + 1] ?? 0) - (vector.data.offsets[row] ?? 0)
    : 0;
}

/** Exact next-row need, with enough capacity for the completed prefix and the next row. */
export function memoryNeed(
  columnId: number,
  row: number,
  rows: number,
  shape: MemoryOutputLayout,
  varlenBytes: number,
): MemoryOutputNeed {
  return {
    columnId,
    row,
    rows,
    shape,
    varlenBytes,
    bytes: memoryOutputBytes(shape, rows, varlenBytes),
  };
}

/** Whether a prepared row can be written, without changing any buffer or output metadata. */
export function acceptsMemoryRow(
  target: FlatVector,
  source: FlatVector,
  from: number,
  at: number,
  varlenBytes: number,
): boolean {
  const s = source.data,
    t = target.data;
  if (s.layout !== t.layout || (target.validity !== null && target.validity.length * 32 <= at))
    return false;
  const valid = memoryValid(source, from);
  if (!valid && target.validity === null) return false;
  switch (t.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64":
      return t.values.length > at;
    case "varlen":
      return t.offsets.length > at + 1 && t.bytes.length >= varlenBytes;
    case "fixed16":
      return t.bytes.length >= (at + 1) * 16;
    case "int64":
      return (
        s.layout === "int64" && integerFits(t.values, valid ? integerAt(s.values, from) : 0n, at)
      );
    case "interval":
      return (
        s.layout === "interval" &&
        t.months.length > at &&
        t.days.length > at &&
        integerFits(t.micros, valid ? integerAt(s.micros, from) : 0n, at)
      );
    case "decimal": {
      if (s.layout !== "decimal") return false;
      const scale = s.scale ?? s.scales?.[from] ?? 0;
      const special = valid ? (s.specials?.[from] ?? 0) : 0;
      if (
        (t.scale === null
          ? t.scales === null || t.scales.length <= at
          : valid && t.scale !== scale) ||
        (t.specials === null ? special !== 0 : t.specials.length <= at)
      )
        return false;
      const c = t.coefficients;
      // The caller owns/precharges wide pointer and BigInt slot capacity (ChunkOutput).
      // Native storage's 128-bit bound does not narrow a stronger prepared destination.
      if (c.repr === "wide") return c.values.length > at;
      const value = valid ? coefficient(s, from) : 0n;
      return c.repr === "int128" ? c.limbs.length >= (at + 1) * 4 : integerFits(c, value, at);
    }
  }
}
function coefficient(data: Extract<VectorData, { layout: "decimal" }>, row: number): bigint {
  const c = data.coefficients;
  return c.repr === "int128"
    ? int128At(c.limbs, row)
    : c.repr === "wide"
      ? (c.values[row] ?? 0n)
      : integerAt(c, row);
}

/** Describe the least layout for this row; a caller can instead prepare the hint's stable tier. */
export function memoryRowLayout(source: FlatVector, row: number): MemoryOutputLayout {
  const s = source.data,
    valid = memoryValid(source, row);
  let integer: MemoryOutputLayout["integer"] = null;
  if (s.layout === "int64" || s.layout === "interval") {
    const value = valid ? integerAt(s.layout === "int64" ? s.values : s.micros, row) : 0n;
    integer = Number.isSafeInteger(Number(value)) ? "safe" : "int64";
  } else if (s.layout === "decimal") {
    const value = valid ? coefficient(s, row) : 0n;
    integer = Number.isSafeInteger(Number(value))
      ? "safe"
      : value >= -(2n ** 63n) && value < 2n ** 63n
        ? "int64"
        : "int128";
    if (value < INT128_MIN || value > INT128_MAX)
      throw new RangeError("A memory column exceeds its stored decimal tier");
  }
  return {
    layout: s.layout,
    validity: !valid,
    integer,
    scales: s.layout === "decimal" && s.scale === null,
    scale: s.layout === "decimal" ? s.scale : null,
    specials: s.layout === "decimal" && valid && (s.specials?.[row] ?? 0) !== 0,
  };
}

function setInt128Safe(limbs: Uint32Array, index: number, value: number): void {
  const hi = Math.floor(value / 4_294_967_296);
  const lo = (value - hi * 4_294_967_296) >>> 0;
  const sign = hi < 0 ? 0xffff_ffff : 0;
  const base = index * 4;
  limbs[base] = lo;
  limbs[base + 1] = hi >>> 0;
  limbs[base + 2] = sign;
  limbs[base + 3] = sign;
}

function setValidRange(validity: Uint32Array, start: number, count: number): void {
  const end = start + count;
  const firstWord = start >>> 5;
  const lastWord = (end - 1) >>> 5;
  const firstBit = start & 31;
  const lastBits = end & 31;
  const endMask = lastBits === 0 ? 0xffff_ffff : (1 << lastBits) - 1;
  if (firstWord === lastWord) {
    const startMask = 0xffff_ffff << firstBit;
    validity[firstWord] = ((validity[firstWord] ?? 0) | (startMask & endMask)) >>> 0;
    return;
  }
  validity[firstWord] = ((validity[firstWord] ?? 0) | (0xffff_ffff << firstBit)) >>> 0;
  for (let w = firstWord + 1; w < lastWord; w++) validity[w] = 0xffff_ffff;
  validity[lastWord] = ((validity[lastWord] ?? 0) | endMask) >>> 0;
}

function copyValidRange(
  src: Uint32Array,
  srcStart: number,
  dst: Uint32Array,
  dstStart: number,
  count: number,
): void {
  if ((srcStart & 31) === 0 && (dstStart & 31) === 0) {
    const fullWords = count >>> 5;
    const sw = srcStart >>> 5;
    const dw = dstStart >>> 5;
    for (let w = 0; w < fullWords; w++) dst[dw + w] = src[sw + w] ?? 0;
    const rem = count & 31;
    if (rem > 0) {
      const mask = (1 << rem) - 1;
      dst[dw + fullWords] =
        (((dst[dw + fullWords] ?? 0) & ~mask) | ((src[sw + fullWords] ?? 0) & mask)) >>> 0;
    }
    return;
  }
  for (let k = 0; k < count; k++) {
    const sIdx = srcStart + k;
    const dIdx = dstStart + k;
    const valid = (((src[sIdx >>> 5] ?? 0) >>> (sIdx & 31)) & 1) !== 0;
    const word = dIdx >>> 5;
    const mask = 1 << (dIdx & 31);
    dst[word] = valid ? (dst[word] ?? 0) | mask : (dst[word] ?? 0) & ~mask;
  }
}

/**
 * Copies a contiguous resident run `[srcStart, srcStart + count)` into `[dstStart, dstStart + count)`
 * using bulk typed-array operations when the target layout, capacity, and varlen byte budget accept
 * the entire run. Returns the updated varlen byte total, or `-1` without mutating `target`/`codes`
 * when any row requires the row-by-row acceptance/fallback path.
 */
export function copyMemoryRun(
  source: FlatVector,
  srcStart: number,
  target: FlatVector,
  codes: Int32Array,
  dstStart: number,
  count: number,
  currentBytes: number,
  maxBytes: number,
): number {
  if (count <= 0) return currentBytes;
  const s = source.data;
  const t = target.data;
  if (s.layout !== t.layout || codes.length < dstStart + count) return -1;
  const dstEnd = dstStart + count;
  const srcEnd = srcStart + count;
  if (target.validity === null) {
    if (source.validity !== null) return -1;
  } else if (target.validity.length * 32 < dstEnd) {
    return -1;
  }
  let nextBytes = currentBytes;
  switch (s.layout) {
    case "bool":
    case "i32": {
      if (t.layout !== s.layout || t.values.length < dstEnd || s.values.length < srcEnd) return -1;
      t.values.set(s.values.subarray(srcStart, srcEnd), dstStart);
      break;
    }
    case "f32":
    case "f64": {
      if (t.layout !== s.layout || t.values.length < dstEnd || s.values.length < srcEnd) return -1;
      const width = s.values.BYTES_PER_ELEMENT;
      new Uint8Array(t.values.buffer, t.values.byteOffset + dstStart * width, count * width).set(
        new Uint8Array(s.values.buffer, s.values.byteOffset + srcStart * width, count * width),
      );
      break;
    }
    case "fixed16": {
      if (t.layout !== "fixed16" || t.bytes.length < dstEnd * 16 || s.bytes.length < srcEnd * 16)
        return -1;
      t.bytes.set(s.bytes.subarray(srcStart * 16, srcEnd * 16), dstStart * 16);
      break;
    }
    case "int64": {
      if (
        t.layout !== "int64" ||
        t.values.values.length < dstEnd ||
        s.values.values.length < srcEnd
      )
        return -1;
      if (s.values.repr === "safe" && t.values.repr === "safe") {
        t.values.values.set(s.values.values.subarray(srcStart, srcEnd), dstStart);
      } else if (s.values.repr === "int64" && t.values.repr === "int64") {
        t.values.values.set(s.values.values.subarray(srcStart, srcEnd), dstStart);
      } else if (s.values.repr === "safe" && t.values.repr === "int64") {
        const sv = s.values.values;
        const tv = t.values.values;
        const sValid = source.validity;
        if (sValid === null) {
          for (let k = 0; k < count; k++) tv[dstStart + k] = BigInt(sv[srcStart + k] ?? 0);
        } else {
          for (let k = 0; k < count; k++) {
            const idx = srcStart + k;
            if ((((sValid[idx >>> 5] ?? 0) >>> (idx & 31)) & 1) !== 0) {
              tv[dstStart + k] = BigInt(sv[idx] ?? 0);
            }
          }
        }
      } else {
        return -1;
      }
      break;
    }
    case "interval": {
      if (
        t.layout !== "interval" ||
        t.months.length < dstEnd ||
        t.days.length < dstEnd ||
        t.micros.values.length < dstEnd ||
        s.months.length < srcEnd ||
        s.days.length < srcEnd ||
        s.micros.values.length < srcEnd
      )
        return -1;
      if (s.micros.repr === "safe" && t.micros.repr === "safe") {
        t.months.set(s.months.subarray(srcStart, srcEnd), dstStart);
        t.days.set(s.days.subarray(srcStart, srcEnd), dstStart);
        t.micros.values.set(s.micros.values.subarray(srcStart, srcEnd), dstStart);
      } else if (s.micros.repr === "int64" && t.micros.repr === "int64") {
        t.months.set(s.months.subarray(srcStart, srcEnd), dstStart);
        t.days.set(s.days.subarray(srcStart, srcEnd), dstStart);
        t.micros.values.set(s.micros.values.subarray(srcStart, srcEnd), dstStart);
      } else if (s.micros.repr === "safe" && t.micros.repr === "int64") {
        t.months.set(s.months.subarray(srcStart, srcEnd), dstStart);
        t.days.set(s.days.subarray(srcStart, srcEnd), dstStart);
        const sv = s.micros.values;
        const tv = t.micros.values;
        const sValid = source.validity;
        if (sValid === null) {
          for (let k = 0; k < count; k++) tv[dstStart + k] = BigInt(sv[srcStart + k] ?? 0);
        } else {
          for (let k = 0; k < count; k++) {
            const idx = srcStart + k;
            if ((((sValid[idx >>> 5] ?? 0) >>> (idx & 31)) & 1) !== 0) {
              tv[dstStart + k] = BigInt(sv[idx] ?? 0);
            }
          }
        }
      } else {
        return -1;
      }
      break;
    }
    case "decimal": {
      if (t.layout !== "decimal") return -1;
      if (t.scale === null) {
        if (t.scales === null || t.scales.length < dstEnd) return -1;
      } else if (s.scale !== t.scale) {
        return -1;
      }
      if (t.specials === null) {
        if (s.specials !== null) return -1;
      } else if (t.specials.length < dstEnd) {
        return -1;
      }
      const sc = s.coefficients;
      const tc = t.coefficients;
      const sValid = source.validity;
      if (sc.repr === "int128" && tc.repr === "int128") {
        if (tc.limbs.length < dstEnd * 4 || sc.limbs.length < srcEnd * 4) return -1;
        tc.limbs.set(sc.limbs.subarray(srcStart * 4, srcEnd * 4), dstStart * 4);
      } else if (sc.repr === "safe" && tc.repr === "int128") {
        if (tc.limbs.length < dstEnd * 4 || sc.values.length < srcEnd) return -1;
        const sv = sc.values;
        const limbs = tc.limbs;
        if (sValid === null) {
          for (let k = 0; k < count; k++) setInt128Safe(limbs, dstStart + k, sv[srcStart + k] ?? 0);
        } else {
          for (let k = 0; k < count; k++) {
            const idx = srcStart + k;
            if ((((sValid[idx >>> 5] ?? 0) >>> (idx & 31)) & 1) !== 0) {
              setInt128Safe(limbs, dstStart + k, sv[idx] ?? 0);
            }
          }
        }
      } else if (sc.repr === "int64" && tc.repr === "int128") {
        if (tc.limbs.length < dstEnd * 4 || sc.values.length < srcEnd) return -1;
        const sv = sc.values;
        const limbs = tc.limbs;
        if (sValid === null) {
          for (let k = 0; k < count; k++) setInt128(limbs, dstStart + k, sv[srcStart + k] ?? 0n);
        } else {
          for (let k = 0; k < count; k++) {
            const idx = srcStart + k;
            if ((((sValid[idx >>> 5] ?? 0) >>> (idx & 31)) & 1) !== 0) {
              setInt128(limbs, dstStart + k, sv[idx] ?? 0n);
            }
          }
        }
      } else if (sc.repr === "safe" && tc.repr === "safe") {
        if (tc.values.length < dstEnd || sc.values.length < srcEnd) return -1;
        tc.values.set(sc.values.subarray(srcStart, srcEnd), dstStart);
      } else if (sc.repr === "int64" && tc.repr === "int64") {
        if (tc.values.length < dstEnd || sc.values.length < srcEnd) return -1;
        tc.values.set(sc.values.subarray(srcStart, srcEnd), dstStart);
      } else {
        return -1;
      }
      if (t.scales !== null) {
        if (s.scale !== null) t.scales.fill(s.scale, dstStart, dstEnd);
        else if (s.scales !== null) t.scales.set(s.scales.subarray(srcStart, srcEnd), dstStart);
        else t.scales.fill(0, dstStart, dstEnd);
      }
      if (t.specials !== null) {
        if (s.specials === null) t.specials.fill(0, dstStart, dstEnd);
        else t.specials.set(s.specials.subarray(srcStart, srcEnd), dstStart);
      }
      break;
    }
    case "varlen": {
      if (t.layout !== "varlen" || t.offsets.length <= dstEnd || s.offsets.length <= srcEnd)
        return -1;
      const sOff = s.offsets;
      const tOff = t.offsets;
      const sBase = sOff[srcStart] ?? 0;
      const sEndByte = sOff[srcEnd] ?? sBase;
      const maxSpan = sEndByte - sBase;
      const tBase = dstStart === 0 ? 0 : (tOff[dstStart] ?? 0);
      if (
        maxSpan < 0 ||
        currentBytes + maxSpan > t.bytes.length ||
        tBase + maxSpan > t.bytes.length
      )
        return -1;
      // Only break out for the cooperative byte-run bound when a multi-row run crosses it;
      // a single oversized row or a prefix crossing `maxBytes` falls back to row-by-row.
      if (currentBytes + maxSpan > maxBytes) return -1;
      if (dstStart === 0) tOff[0] = 0;
      if (source.validity === null) {
        if (maxSpan > 0) t.bytes.set(s.bytes.subarray(sBase, sEndByte), tBase);
        const delta = tBase - sBase;
        for (let k = 1; k <= count; k++) tOff[dstStart + k] = (sOff[srcStart + k] ?? 0) + delta;
        nextBytes = currentBytes + maxSpan;
      } else {
        const sValid = source.validity;
        const sBytes = s.bytes;
        const tBytes = t.bytes;
        let outPos = tBase;
        let copiedBytes = 0;
        for (let k = 0; k < count; k++) {
          const idx = srcStart + k;
          if ((((sValid[idx >>> 5] ?? 0) >>> (idx & 31)) & 1) !== 0) {
            const a = sOff[idx] ?? 0;
            const b = sOff[idx + 1] ?? a;
            const len = b - a;
            if (len > 0) {
              tBytes.set(sBytes.subarray(a, b), outPos);
              outPos += len;
              copiedBytes += len;
            }
          }
          tOff[dstStart + k + 1] = outPos;
        }
        nextBytes = currentBytes + copiedBytes;
      }
      break;
    }
  }
  if (target.validity !== null) {
    if (source.validity === null) setValidRange(target.validity, dstStart, count);
    else copyValidRange(source.validity, srcStart, target.validity, dstStart, count);
  }
  for (let k = dstStart; k < dstEnd; k++) codes[k] = k;
  target.length = dstEnd;
  return nextBytes;
}

/** Copies only a row that acceptsMemoryRow already admitted. All storage belongs to the caller. */
export function copyMemoryRow(
  source: FlatVector,
  from: number,
  target: FlatVector,
  at: number,
): void {
  const valid = memoryValid(source, from),
    s = source.data,
    t = target.data;
  if (target.validity !== null) {
    const word = at >>> 5,
      mask = 1 << (at & 31);
    target.validity[word] = valid
      ? (target.validity[word] ?? 0) | mask
      : (target.validity[word] ?? 0) & ~mask;
  }
  if (s.layout === "varlen" && t.layout === "varlen") {
    const begin = at === 0 ? 0 : (t.offsets[at] ?? 0);
    if (at === 0) t.offsets[0] = 0;
    const length = memoryValueBytes(source, from);
    if (valid)
      t.bytes.set(s.bytes.subarray(s.offsets[from] ?? 0, (s.offsets[from] ?? 0) + length), begin);
    t.offsets[at + 1] = begin + length;
  } else if (valid) {
    switch (s.layout) {
      case "bool":
      case "i32":
        if (t.layout === s.layout) t.values[at] = s.values[from] ?? 0;
        break;
      case "f32":
      case "f64":
        // Copy raw bytes, preserving signaling NaN payloads as well as -0.
        if (t.layout === s.layout) {
          const width = s.values.BYTES_PER_ELEMENT;
          new Uint8Array(t.values.buffer, t.values.byteOffset + at * width, width).set(
            new Uint8Array(s.values.buffer, s.values.byteOffset + from * width, width),
          );
        }
        break;
      case "int64":
        if (t.layout === "int64") putInteger(t.values, integerAt(s.values, from), at);
        break;
      case "fixed16":
        if (t.layout === "fixed16")
          t.bytes.set(s.bytes.subarray(from * 16, (from + 1) * 16), at * 16);
        break;
      case "interval":
        if (t.layout === "interval") {
          t.months[at] = s.months[from] ?? 0;
          t.days[at] = s.days[from] ?? 0;
          putInteger(t.micros, integerAt(s.micros, from), at);
        }
        break;
      case "decimal":
        if (t.layout === "decimal") {
          if (t.scales !== null) t.scales[at] = s.scale ?? s.scales?.[from] ?? 0;
          if (t.specials !== null) t.specials[at] = s.specials?.[from] ?? 0;
          const value = coefficient(s, from),
            c = t.coefficients;
          if (c.repr === "int128") setInt128(c.limbs, at, value);
          else if (c.repr === "wide") c.values[at] = value;
          else putInteger(c, value, at);
        }
        break;
    }
  }
  target.length = at + 1;
}
