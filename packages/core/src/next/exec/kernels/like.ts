/** LIKE over UTF-8 code points, no regex, recursion, decoded row or pattern-sized scratch.
 * PostgreSQL like_match.c owns wildcard/escape traversal, including reachable 22025 errors.
 */
import { likeLower } from "./like-case.js";
import type { ScalarExpr, Collation } from "../../ir/ir.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import { compileSimilarTo, type PosixRegex } from "./regex.js";
import {
  countIn,
  rowsIn,
  flatOf,
  slotIndex,
  isValidSlot,
  setValidity,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const UTF8_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });
/** A dictionary entry not matched yet (0 false, 1 true, 2 NULL entry). */
const UNKNOWN = 3;

function invalidEscape(): never {
  throw new ExecutionError(
    "LIKE pattern must not end with escape character",
    "MINNOW_INVALID_ESCAPE",
    "22025",
  );
}
function width(c: number): number {
  return c < 128 ? 1 : c < 224 ? 2 : c < 240 ? 3 : 4;
}
function point(b: Uint8Array, i: number): number {
  const c = b[i] ?? 0;
  if (c < 128) return c;
  if (c < 224) return ((c & 31) << 6) | ((b[i + 1] ?? 0) & 63);
  if (c < 240) return ((c & 15) << 12) | (((b[i + 1] ?? 0) & 63) << 6) | ((b[i + 2] ?? 0) & 63);
  return (
    ((c & 7) << 18) |
    (((b[i + 1] ?? 0) & 63) << 12) |
    (((b[i + 2] ?? 0) & 63) << 6) |
    ((b[i + 3] ?? 0) & 63)
  );
}
/** Last-percent retry is equivalent to ordered LIKE search; fixed cursors own all state. */
export function matchLike(
  t: Uint8Array,
  from: number,
  end: number,
  p: Uint8Array,
  start: number,
  stop: number,
  escape: number,
  insensitive: boolean,
  unicode = true,
): boolean {
  let i = from,
    j = start,
    retry = -1,
    suffix = -1;
  while (i < end) {
    let c = j < stop ? point(p, j) : -1;
    if (c === 37 && c !== escape) {
      do {
        j += width(p[j] ?? 0);
        if (j === stop) return true;
        c = point(p, j);
        if (c === 95 && c !== escape) {
          if (i === end) return false;
          i += width(t[i] ?? 0);
        } else if (c !== 37 || c === escape) break;
      } while (j < stop);
      if (c === escape && j + width(p[j] ?? 0) === stop) invalidEscape();
      suffix = j;
      retry = i;
      continue;
    }
    let next = j;
    if (c === escape) {
      next += width(p[next] ?? 0);
      if (next === stop) invalidEscape();
      c = point(p, next);
    }
    if (
      j < stop &&
      ((c === 95 && point(p, j) !== escape) ||
        (insensitive ? likeLower(c, unicode) : c) ===
          (insensitive ? likeLower(point(t, i), unicode) : point(t, i)))
    ) {
      i += width(t[i] ?? 0);
      j = next + width(p[next] ?? 0);
      continue;
    }
    if (suffix < 0 || retry === end) return false;
    retry += width(t[retry] ?? 0);
    i = retry;
    j = suffix;
  }
  while (j < stop && point(p, j) === 37 && escape !== 37) j += 1;
  return j === stop;
}

type FastLikePlan =
  | { readonly kind: "any" }
  | { readonly kind: "exact"; readonly needle: Uint8Array }
  | { readonly kind: "prefix"; readonly needle: Uint8Array }
  | { readonly kind: "suffix"; readonly needle: Uint8Array }
  | {
      readonly kind: "contains";
      readonly needle: Uint8Array;
      readonly anchorOffset: number;
      readonly anchorByte: number;
      readonly skip: Int32Array | null;
    };

/** Rough rarity score so `Uint8Array.indexOf` anchors on a low-frequency byte (ties prefer later). */
function byteRarity(b: number): number {
  if (b >= 0x80) return 5;
  if (b === 0x20) return 0; // space
  if (b >= 0x30 && b <= 0x39) return 4; // digit
  if (b >= 0x41 && b <= 0x5a) return 4; // uppercase ASCII
  if (b < 0x61 || b > 0x7a) return 4; // punctuation / control
  // Lowercase English frequency tiers
  switch (b) {
    case 0x65: // e
    case 0x74: // t
    case 0x61: // a
    case 0x6f: // o
    case 0x69: // i
    case 0x6e: // n
    case 0x73: // s
    case 0x72: // r
      return 1;
    case 0x68: // h
    case 0x64: // d
    case 0x6c: // l
    case 0x75: // u
    case 0x63: // c
    case 0x6d: // m
      return 2;
    default:
      return 3;
  }
}

/**
 * Classifies a case-sensitive LIKE pattern into an exact byte-level fast plan when it contains
 * no `_` wildcards, no trailing unescaped escape (which may raise 22025 conditionally), and at
 * most one literal segment surrounded by optional `%` wildcards.
 */
function analyzeFastLike(
  p: Uint8Array,
  start: number,
  stop: number,
  escape: number,
): FastLikePlan | null {
  if (escape === 37) return null; // ESCAPE '%' is exotic; keep general matcher
  let leadingPct = false;
  let trailingPct = false;
  let pos = start;
  while (pos < stop && p[pos] === 37) {
    leadingPct = true;
    pos++;
  }
  if (pos === stop) {
    return leadingPct ? { kind: "any" } : { kind: "exact", needle: new Uint8Array(0) };
  }
  const lit: number[] = [];
  let sawInnerPct = false;
  while (pos < stop) {
    const b = p[pos] ?? 0;
    if (b === 37) {
      // Collapse trailing `%`s; any literal after a second `%` falls back to general matcher.
      while (pos < stop && p[pos] === 37) pos++;
      if (pos === stop) {
        trailingPct = true;
        break;
      }
      sawInnerPct = true;
      break;
    }
    const c = point(p, pos);
    const w = width(b);
    if (c === escape) {
      pos += w;
      if (pos >= stop) return null; // trailing escape may raise 22025 depending on text
      const ew = width(p[pos] ?? 0);
      for (let k = 0; k < ew; k++) lit.push(p[pos + k] ?? 0);
      pos += ew;
      continue;
    }
    if (c === 95) return null; // `_` wildcard
    for (let k = 0; k < w; k++) lit.push(p[pos + k] ?? 0);
    pos += w;
  }
  if (sawInnerPct) return null;
  const needle = Uint8Array.from(lit);
  if (needle.length === 0)
    return leadingPct || trailingPct ? { kind: "any" } : { kind: "exact", needle };
  if (leadingPct && trailingPct) {
    let bestOff = needle.length - 1;
    let bestScore = byteRarity(needle[bestOff] ?? 0);
    for (let k = needle.length - 2; k >= 0; k--) {
      const s = byteRarity(needle[k] ?? 0);
      if (s > bestScore) {
        bestScore = s;
        bestOff = k;
      }
    }
    let skip: Int32Array | null = null;
    if (needle.length >= 3) {
      skip = new Int32Array(256);
      skip.fill(needle.length);
      const last = needle.length - 1;
      for (let k = 0; k < last; k++) skip[needle[k] ?? 0] = last - k;
    }
    return {
      kind: "contains",
      needle,
      anchorOffset: bestOff,
      anchorByte: needle[bestOff] ?? 0,
      skip,
    };
  }
  if (trailingPct) return { kind: "prefix", needle };
  if (leadingPct) return { kind: "suffix", needle };
  return { kind: "exact", needle };
}

function isValidTextSlot(v: Vector, row: number): boolean {
  if (!isValidSlot(v, row)) return false;
  if (v.form === "dictionary" && v.dictionary.validity !== null) {
    const code = v.codes[row] ?? 0;
    return ((v.dictionary.validity[code >>> 5] ?? 0) & (1 << (code & 31))) !== 0;
  }
  return true;
}

function bytesEqualAt(
  hay: Uint8Array,
  at: number,
  needle: Uint8Array,
  nStart: number,
  nLen: number,
): boolean {
  for (let k = 0; k < nLen; k++) {
    if (hay[at + k] !== needle[nStart + k]) return false;
  }
  return true;
}

function matchFastSingle(
  bytes: Uint8Array,
  from: number,
  end: number,
  plan: FastLikePlan,
): boolean {
  if (plan.kind === "any") return true;
  const needle = plan.needle;
  const nLen = needle.length;
  const len = end - from;
  if (len < nLen) return false;
  switch (plan.kind) {
    case "exact":
      return len === nLen && bytesEqualAt(bytes, from, needle, 0, nLen);
    case "prefix":
      return bytesEqualAt(bytes, from, needle, 0, nLen);
    case "suffix":
      return bytesEqualAt(bytes, end - nLen, needle, 0, nLen);
    case "contains": {
      const anchorOff = plan.anchorOffset;
      const anchorByte = plan.anchorByte;
      const maxHit = end - nLen + anchorOff;
      const b0 = needle[0] ?? 0;
      const bLast = needle[nLen - 1] ?? 0;
      let pos = from + anchorOff;
      while (pos <= maxHit) {
        const hit = bytes.indexOf(anchorByte, pos);
        if (hit === -1 || hit > maxHit) return false;
        const start = hit - anchorOff;
        if (
          bytes[start] === b0 &&
          bytes[start + nLen - 1] === bLast &&
          (nLen <= 2 || bytesEqualAt(bytes, start + 1, needle, 1, nLen - 2))
        ) {
          return true;
        }
        pos = hit + 1;
      }
      return false;
    }
  }
}

/** ASCII A-Z to a-z; other bytes unchanged. */
function foldByte(b: number): number {
  return b >= 65 && b <= 90 ? b + 32 : b;
}

function foldedEqualAt(hay: Uint8Array, at: number, needle: Uint8Array, nLen: number): boolean {
  for (let k = 0; k < nLen; k++) if (foldByte(hay[at + k] ?? 0) !== needle[k]) return false;
  return true;
}

/**
 * `matchFastSingle` for ILIKE: `plan`'s needle is the lowercased ASCII pattern literal, and each
 * text byte folds A-Z. Exact only where folding bytes is `likeLower` on code points: the caller
 * keeps rows with a non-ASCII byte off this path under a Unicode ctype (a KELVIN SIGN lowers to
 * "k"). Under C/POSIX only A-Z fold, and a multibyte character never equals an ASCII byte.
 */
function matchFoldedSingle(
  bytes: Uint8Array,
  from: number,
  end: number,
  plan: FastLikePlan,
): boolean {
  if (plan.kind === "any") return true;
  const needle = plan.needle;
  const nLen = needle.length;
  const len = end - from;
  if (len < nLen) return false;
  switch (plan.kind) {
    case "exact":
      return len === nLen && foldedEqualAt(bytes, from, needle, nLen);
    case "prefix":
      return foldedEqualAt(bytes, from, needle, nLen);
    case "suffix":
      return foldedEqualAt(bytes, end - nLen, needle, nLen);
    case "contains": {
      const b0 = needle[0] ?? 0;
      for (let at = from; at <= end - nLen; at++)
        if (foldByte(bytes[at] ?? 0) === b0 && foldedEqualAt(bytes, at, needle, nLen)) return true;
      return false;
    }
  }
}

function asciiOnly(bytes: Uint8Array, from: number, end: number): boolean {
  for (let i = from; i < end; i++) if ((bytes[i] ?? 0) >= 0x80) return false;
  return true;
}

/**
 * The fast plan of an ILIKE pattern of ASCII bytes, over its lowercased bytes; null when the
 * pattern has a non-ASCII byte or its escape is an ASCII letter (lowering would turn the
 * opposite-case letter in the pattern into an escape character, violating PostgreSQL's
 * case-sensitive escape rule).
 */
function analyzeFoldedLike(
  p: Uint8Array,
  start: number,
  stop: number,
  escape: number,
): FastLikePlan | null {
  if ((escape >= 65 && escape <= 90) || (escape >= 97 && escape <= 122)) return null;
  const lowered = new Uint8Array(stop - start);
  for (let i = start; i < stop; i++) {
    const b = p[i] ?? 0;
    if (b >= 0x80) return null;
    lowered[i - start] = foldByte(b);
  }
  return analyzeFastLike(lowered, 0, lowered.length, escape);
}

/**
 * Whole-buffer Boyer-Moore-Horspool (for needles >= 3 bytes) or `Uint8Array.indexOf` (1-2 bytes)
 * sweep for dense `flat` text batches with `%literal%`.
 */
function evalDenseContainsFlat(
  bytes: Uint8Array,
  offsets: Int32Array,
  count: number,
  plan: Extract<FastLikePlan, { kind: "contains" }>,
  negated: boolean,
  out: Uint8Array,
): void {
  const missVal = negated ? 1 : 0;
  const hitVal = negated ? 0 : 1;
  out.fill(missVal, 0, count);
  if (count === 0) return;
  const needle = plan.needle;
  const nLen = needle.length;
  const bufStart = offsets[0] ?? 0;
  const bufEnd = offsets[count] ?? 0;
  if (bufEnd - bufStart < nLen) return;

  const advanceRow = (rowIdx: number, start: number): number => {
    if ((offsets[rowIdx + 1] ?? 0) <= start) {
      let step = 1;
      while (rowIdx + step < count && (offsets[rowIdx + step + 1] ?? 0) <= start) {
        rowIdx += step;
        step <<= 1;
      }
      let lo = rowIdx + 1;
      let hi = Math.min(count - 1, rowIdx + step);
      while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if ((offsets[mid + 1] ?? 0) <= start) lo = mid + 1;
        else hi = mid;
      }
      return lo;
    }
    return rowIdx;
  };

  const skip = plan.skip;
  if (skip !== null) {
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const last = nLen - 1;
    const bLast = needle[last] as number;
    const b0 = needle[0] as number;
    let pos = bufStart + last;
    let rowIdx = 0;
    while (pos < bufEnd) {
      const b = bytes[pos] as number;
      if (b === bLast) {
        const start = pos - last;
        if ((bytes[start] as number) === b0) {
          let k = last - 1;
          while (k > 0 && (bytes[start + k] as number) === (needle[k] as number)) k--;
          if (k === 0) {
            rowIdx = advanceRow(rowIdx, start);
            const rowEnd = offsets[rowIdx + 1] as number;
            if (start >= (offsets[rowIdx] as number) && pos < rowEnd) {
              out[rowIdx] = hitVal;
              rowIdx++;
              if (rowIdx >= count) break;
              const nextStart = (offsets[rowIdx] as number) + last;
              pos = nextStart > pos ? nextStart : pos + 1;
              continue;
            }
          }
        }
      }
      pos += skip[b] as number;
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return;
  }

  const anchorOff = plan.anchorOffset;
  const anchorByte = plan.anchorByte;
  const b0 = needle[0] ?? 0;
  const bLast = needle[nLen - 1] ?? 0;
  let pos = bufStart + anchorOff;
  const maxAnchor = bufEnd - nLen + anchorOff;
  let rowIdx = 0;

  while (pos <= maxAnchor) {
    const hit = bytes.indexOf(anchorByte, pos);
    if (hit === -1 || hit > maxAnchor) break;
    const start = hit - anchorOff;
    if (
      bytes[start] === b0 &&
      bytes[start + nLen - 1] === bLast &&
      (nLen <= 2 || bytesEqualAt(bytes, start + 1, needle, 1, nLen - 2))
    ) {
      rowIdx = advanceRow(rowIdx, start);
      const rowEnd = offsets[rowIdx + 1] ?? 0;
      if (start >= (offsets[rowIdx] ?? 0) && start + nLen <= rowEnd) {
        out[rowIdx] = hitVal;
        rowIdx++;
        if (rowIdx >= count) break;
        const nextPos = (offsets[rowIdx] ?? bufEnd) + anchorOff;
        pos = nextPos > hit + 1 ? nextPos : hit + 1;
        continue;
      }
    }
    pos = hit + 1;
  }
}

export function compileLike(
  mode: "like" | "ilike" | "similar",
  negated: boolean,
  arg: Compiled,
  pattern: Compiled,
  escape: string | null,
  collation: Collation | undefined,
  arena: OutputArena,
): Compiled {
  if (collation != null && !["C", "POSIX", "default"].includes(collation))
    throw new UnsupportedPlanError(`LIKE under collation ${collation}`);
  if (arg.type.kind !== "text" || pattern.type.kind !== "text")
    throw new UnsupportedPlanError("LIKE over non-text input");
  const esc = escape ?? "\\";
  // Invalid ESCAPE is an execution error, after strict NULL propagation, never prepare-time.
  const e = esc.length === 0 ? -1 : (esc.codePointAt(0) ?? -1);
  const validEscape = esc.length === 0 || esc.length === (e > 65535 ? 2 : 1);
  const out = arena.flat({ kind: "bool" });
  const unicode = collation !== "C" && collation !== "POSIX";
  if (mode === "similar") {
    let cachedPattern: string | undefined;
    let cachedRegex: PosixRegex | undefined;
    return {
      type: { kind: "bool" },
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const a = arg.evaluate(batch, rows),
          b = pattern.evaluate(batch, rows),
          av = flatOf(a),
          bv = flatOf(b);
        if (av.data.layout !== "varlen" || bv.data.layout !== "varlen")
          throw new TypeError("SIMILAR TO text layout");
        const values = (out.vector.data as { values: Uint8Array }).values;
        let nulls = false;
        for (let k = 0; k < countIn(rows, batch.length); k++) {
          const row = rowsIn(rows)[k] ?? 0;
          if (!isValidTextSlot(b, row)) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          if (!validEscape)
            throw new ExecutionError("invalid escape string", "MINNOW_INVALID_ESCAPE", "22025");
          if (!isValidTextSlot(a, row)) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          const ai = slotIndex(a, row),
            bi = slotIndex(b, row);
          const patStr = UTF8_DECODER.decode(
            bv.data.bytes.subarray(bv.data.offsets[bi] ?? 0, bv.data.offsets[bi + 1] ?? 0),
          );
          if (cachedRegex === undefined || cachedPattern !== patStr) {
            cachedRegex = compileSimilarTo(patStr, esc);
            cachedPattern = patStr;
          }
          const srcStr = UTF8_DECODER.decode(
            av.data.bytes.subarray(av.data.offsets[ai] ?? 0, av.data.offsets[ai + 1] ?? 0),
          );
          const matched = cachedRegex.test(srcStr);
          values[row] = +(negated ? !matched : matched);
          setValidity(out.validity, row, true);
        }
        out.vector.length = batch.length;
        out.vector.validity = nulls ? out.validity : null;
        return out.vector;
      },
    };
  }

  // Cache compiled fast plan for constant patterns + per-dictionary match results.
  let cachedPatVec: FlatVector | null = null;
  let cachedFastPlan: FastLikePlan | null | undefined = undefined;
  let cachedDictId = -1;
  let cachedDictVec: FlatVector | null = null;
  let cachedDictPatVec: FlatVector | null = null;
  let cachedDictResults: Uint8Array | null = null;
  let cachedDictHasNulls = false;
  // Lazy per-entry answers for other constant patterns over a dictionary (UNKNOWN until needed).
  let lazyDictId = -1;
  let lazyDictVec: FlatVector | null = null;
  let lazyPatVec: FlatVector | null = null;
  let lazyResults: Uint8Array | null = null;
  // The case-folded plan of a constant ILIKE pattern.
  let foldedPatVec: FlatVector | null = null;
  let foldedPlan: FastLikePlan | null = null;

  return {
    type: { kind: "bool" },
    evaluate(batch: Batch, rows: Selection | null): Vector {
      const a = arg.evaluate(batch, rows),
        b = pattern.evaluate(batch, rows),
        av = flatOf(a),
        bv = flatOf(b);
      if (av.data.layout !== "varlen" || bv.data.layout !== "varlen")
        throw new TypeError("LIKE text layout");
      const values = (out.vector.data as { values: Uint8Array }).values;
      const count = countIn(rows, batch.length);

      // Fast path for constant non-null pattern with valid escape on case-sensitive LIKE.
      if (mode === "like" && validEscape && b.form === "constant" && isValidSlot(b, 0)) {
        if (cachedPatVec !== bv) {
          cachedPatVec = bv;
          cachedFastPlan = analyzeFastLike(
            bv.data.bytes,
            bv.data.offsets[0] ?? 0,
            bv.data.offsets[1] ?? 0,
            e,
          );
        }
        const fastPlan = cachedFastPlan;
        if (fastPlan !== null && fastPlan !== undefined) {
          // Dictionary-encoded column: evaluate LIKE once per unique dictionary entry!
          // Entry value 2 denotes a NULL dictionary slot (`dict.validity` cleared).
          if (a.form === "dictionary") {
            const dict = a.dictionary;
            if (
              cachedDictId !== a.dictionaryId ||
              cachedDictVec !== dict ||
              cachedDictPatVec !== bv ||
              cachedDictResults === null
            ) {
              const dLen = dict.length;
              const dVal = dict.validity;
              const res = new Uint8Array(dLen);
              const dBytes = av.data.bytes;
              const dOffsets = av.data.offsets;
              let hasNulls = false;
              for (let d = 0; d < dLen; d++) {
                if (dVal !== null && ((dVal[d >>> 5] ?? 0) & (1 << (d & 31))) === 0) {
                  res[d] = 2;
                  hasNulls = true;
                } else {
                  const m = matchFastSingle(
                    dBytes,
                    dOffsets[d] ?? 0,
                    dOffsets[d + 1] ?? 0,
                    fastPlan,
                  );
                  res[d] = +(negated ? !m : m);
                }
              }
              cachedDictId = a.dictionaryId;
              cachedDictVec = dict;
              cachedDictPatVec = bv;
              cachedDictResults = res;
              cachedDictHasNulls = hasNulls;
            }
            const codes = a.codes;
            const dRes = cachedDictResults;
            const aVal = a.validity;
            if (rows === null) {
              if (!cachedDictHasNulls) {
                if (aVal === null) {
                  for (let i = 0; i < count; i++) values[i] = dRes[codes[i] ?? 0] ?? 0;
                  out.vector.length = batch.length;
                  out.vector.validity = null;
                  return out.vector;
                }
                const words = (batch.length + 31) >>> 5;
                for (let w = 0; w < words; w++) out.validity[w] = aVal[w] ?? 0;
                for (let i = 0; i < count; i++) values[i] = dRes[codes[i] ?? 0] ?? 0;
                out.vector.length = batch.length;
                out.vector.validity = out.validity;
                return out.vector;
              }
              let nulls = false;
              for (let i = 0; i < count; i++) {
                if (aVal !== null && ((aVal[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
                  setValidity(out.validity, i, false);
                  nulls = true;
                  continue;
                }
                const r = dRes[codes[i] ?? 0] ?? 2;
                if (r === 2) {
                  setValidity(out.validity, i, false);
                  nulls = true;
                  continue;
                }
                values[i] = r;
                setValidity(out.validity, i, true);
              }
              out.vector.length = batch.length;
              out.vector.validity = nulls ? out.validity : null;
              return out.vector;
            }
            const active = rowsIn(rows);
            let nulls = false;
            for (let k = 0; k < count; k++) {
              const row = active[k] ?? 0;
              if (aVal !== null && ((aVal[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
                setValidity(out.validity, row, false);
                nulls = true;
                continue;
              }
              const r = dRes[codes[row] ?? 0] ?? 2;
              if (r === 2) {
                setValidity(out.validity, row, false);
                nulls = true;
                continue;
              }
              values[row] = r;
              setValidity(out.validity, row, true);
            }
            out.vector.length = batch.length;
            out.vector.validity = nulls ? out.validity : null;
            return out.vector;
          }

          // Flat dense batch (`rows === null`): whole-buffer SIMD `indexOf` sweep for `%literal%`!
          if (a.form === "flat" && rows === null) {
            const aBytes = av.data.bytes;
            const aOffsets = av.data.offsets;
            if (fastPlan.kind === "contains") {
              evalDenseContainsFlat(aBytes, aOffsets, count, fastPlan, negated, values);
            } else if (fastPlan.kind === "any") {
              values.fill(negated ? 0 : 1, 0, count);
            } else {
              const hitVal = negated ? 0 : 1;
              const missVal = negated ? 1 : 0;
              for (let i = 0; i < count; i++) {
                values[i] = matchFastSingle(
                  aBytes,
                  aOffsets[i] ?? 0,
                  aOffsets[i + 1] ?? 0,
                  fastPlan,
                )
                  ? hitVal
                  : missVal;
              }
            }
            out.vector.length = batch.length;
            const aVal = a.validity;
            if (aVal === null) {
              out.vector.validity = null;
            } else {
              const words = (batch.length + 31) >>> 5;
              for (let w = 0; w < words; w++) out.validity[w] = aVal[w] ?? 0;
              out.vector.validity = out.validity;
            }
            return out.vector;
          }

          // Flat with selection or constant `a`
          const aBytes = av.data.bytes;
          const aOffsets = av.data.offsets;
          const active = rowsIn(rows);
          const hitVal = negated ? 0 : 1;
          const missVal = negated ? 1 : 0;
          let nulls = false;
          for (let k = 0; k < count; k++) {
            const row = active[k] ?? 0;
            if (!isValidTextSlot(a, row)) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const ai = slotIndex(a, row);
            values[row] = matchFastSingle(
              aBytes,
              aOffsets[ai] ?? 0,
              aOffsets[ai + 1] ?? 0,
              fastPlan,
            )
              ? hitVal
              : missVal;
            setValidity(out.validity, row, true);
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }
      }

      // Any other constant pattern over a dictionary (`_`, an inner `%`, ILIKE): each entry is
      // matched at most once, when a row first needs it, so an entry no row reaches cannot
      // raise the pattern's 22025.
      if (validEscape && b.form === "constant" && isValidSlot(b, 0) && a.form === "dictionary") {
        const dict = a.dictionary;
        if (
          lazyDictId !== a.dictionaryId ||
          lazyDictVec !== dict ||
          lazyPatVec !== bv ||
          lazyResults === null
        ) {
          lazyDictId = a.dictionaryId;
          lazyDictVec = dict;
          lazyPatVec = bv;
          lazyResults = new Uint8Array(dict.length).fill(UNKNOWN);
        } else if (lazyResults.length < dict.length) {
          const grown = new Uint8Array(dict.length).fill(UNKNOWN);
          grown.set(lazyResults);
          lazyResults = grown;
        }
        const results = lazyResults;
        const codes = a.codes;
        const aVal = a.validity;
        const pStart = bv.data.offsets[0] ?? 0,
          pStop = bv.data.offsets[1] ?? 0;
        const dVal = dict.validity;
        const active = rowsIn(rows);
        let nulls = false;
        for (let k = 0; k < count; k++) {
          const row = active[k] ?? 0;
          if (aVal !== null && ((aVal[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          const code = codes[row] ?? 0;
          let r = results[code] ?? UNKNOWN;
          if (r === UNKNOWN) {
            if (dVal !== null && ((dVal[code >>> 5] ?? 0) & (1 << (code & 31))) === 0) r = 2;
            else {
              const m = matchLike(
                av.data.bytes,
                av.data.offsets[code] ?? 0,
                av.data.offsets[code + 1] ?? 0,
                bv.data.bytes,
                pStart,
                pStop,
                e,
                mode === "ilike",
                unicode,
              );
              r = +(negated ? !m : m);
            }
            results[code] = r;
          }
          if (r === 2) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          values[row] = r;
          setValidity(out.validity, row, true);
        }
        out.vector.length = batch.length;
        out.vector.validity = nulls ? out.validity : null;
        return out.vector;
      }

      // Constant ASCII ILIKE pattern over flat text: case-folded byte matching, rows with a
      // non-ASCII byte under a Unicode ctype take the general matcher.
      if (
        mode === "ilike" &&
        validEscape &&
        b.form === "constant" &&
        isValidSlot(b, 0) &&
        a.form === "flat"
      ) {
        if (foldedPatVec !== bv) {
          foldedPatVec = bv;
          foldedPlan = analyzeFoldedLike(
            bv.data.bytes,
            bv.data.offsets[0] ?? 0,
            bv.data.offsets[1] ?? 0,
            e,
          );
        }
        const plan = foldedPlan;
        if (plan !== null) {
          const aBytes = av.data.bytes,
            aOffsets = av.data.offsets;
          const pStart = bv.data.offsets[0] ?? 0,
            pStop = bv.data.offsets[1] ?? 0;
          const active = rowsIn(rows);
          let nulls = false;
          for (let k = 0; k < count; k++) {
            const row = active[k] ?? 0;
            if (!isValidTextSlot(a, row)) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const from = aOffsets[row] ?? 0,
              end = aOffsets[row + 1] ?? 0;
            const m =
              !unicode || asciiOnly(aBytes, from, end)
                ? matchFoldedSingle(aBytes, from, end, plan)
                : matchLike(aBytes, from, end, bv.data.bytes, pStart, pStop, e, true, unicode);
            values[row] = +(negated ? !m : m);
            setValidity(out.validity, row, true);
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }
      }

      let nulls = false;
      for (let k = 0; k < count; k++) {
        const row = rowsIn(rows)[k] ?? 0;
        if (!isValidTextSlot(b, row)) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        if (!validEscape)
          throw new ExecutionError("invalid escape string", "MINNOW_INVALID_ESCAPE", "22025");
        if (!isValidTextSlot(a, row)) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        const ai = slotIndex(a, row),
          bi = slotIndex(b, row);
        const matched = matchLike(
          av.data.bytes,
          av.data.offsets[ai] ?? 0,
          av.data.offsets[ai + 1] ?? 0,
          bv.data.bytes,
          bv.data.offsets[bi] ?? 0,
          bv.data.offsets[bi + 1] ?? 0,
          e,
          mode === "ilike",
          unicode,
        );
        values[row] = +(negated ? !matched : matched);
        setValidity(out.validity, row, true);
      }
      out.vector.length = batch.length;
      out.vector.validity = nulls ? out.validity : null;
      return out.vector;
    },
  };
}

/** Star proof eligibility: only constant, nonthrowing patterns over safe original inputs. */
export function safeLikePattern(expr: Extract<ScalarExpr, { op: "like" }>): boolean {
  if (
    expr.mode === "similar" ||
    (expr.collation != null && !["C", "POSIX", "default"].includes(expr.collation)) ||
    expr.pattern.op !== "literal"
  )
    return false;
  const v = expr.pattern.value;
  if (!isValidSlot(v, 0)) return true;
  const e = expr.escape ?? "\\",
    cp = e.codePointAt(0) ?? -1;
  if (e.length !== 0 && e.length !== (cp > 65535 ? 2 : 1)) return false;
  if (v.data.layout !== "varlen") return false;
  let i = v.data.offsets[0] ?? 0;
  const end = v.data.offsets[1] ?? 0;
  while (i < end) {
    const c = point(v.data.bytes, i);
    i += width(v.data.bytes[i] ?? 0);
    if (c === cp) {
      if (i === end) return false;
      i += width(v.data.bytes[i] ?? 0);
    }
  }
  return true;
}
