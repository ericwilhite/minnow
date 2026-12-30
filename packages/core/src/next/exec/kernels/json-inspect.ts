/**
 * JSON and JSONB functions with a fixed-width or short result, as batch kernels: json_typeof,
 * json_array_length, `@>` (jsonb_contains) and `?`, `?|`, `?&` (jsonb_exists…).
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import type { Slice, SlicedJob } from "../slices.js";
import { jsonHostOf, type JsonHost, type SlicedEvalNode } from "./json.js";
import { skipSpaceSync, skipStringSync, skipValueSync } from "./json-scan.js";
import {
  CLOSE_ARRAY,
  CLOSE_OBJECT,
  compareKeys,
  countMembers,
  indexWithin,
  isContainer,
  jsonError,
  JsonWalk,
  kindAt,
  OPEN_ARRAY,
  OPEN_OBJECT,
  QUOTE,
  spanOf,
  TextLists,
  type JsonValueSpan,
} from "./jsonb-walk.js";
import { VarlenTextOut } from "./text.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

/** PostgreSQL refuses a document nested past its stack limit (54001) when it compares values. */
const MAX_COMPARE_DEPTH = 2000;
/** Depth up to which a constant RHS of `@>` is precompiled once per batch. */
const MAX_COMPILE_DEPTH = 64;
/** Byte/row cadence for cooperative slice checks inside `@>`. */
const INSPECT_CHECK_BYTES = 16384;
const INSPECT_CHECK_ROWS = 64;
const BACKSLASH = 92;
const COLON = 58;
const COMMA = 44;

/** The type a value's first byte tells. */
function typeName(kind: number): string {
  switch (kind) {
    case OPEN_OBJECT:
      return "object";
    case OPEN_ARRAY:
      return "array";
    case QUOTE:
      return "string";
    case 116:
    case 102:
      return "boolean";
    case 110:
      return "null";
    default:
      return "number";
  }
}

function arrayLength(value: JsonValueSpan, walk: JsonWalk): number {
  const kind = kindAt(value);
  if (kind === OPEN_ARRAY) return countMembers(value, walk);
  throw jsonError(
    kind === OPEN_OBJECT
      ? "cannot get array length of a non-array"
      : "cannot get array length of a scalar",
    "22023",
  );
}

/** A number's end without its fraction's trailing zeros: `1.50`, `1.5` and `1.500` are equal. */
function significantEnd(bytes: Uint8Array, start: number, end: number): number {
  if (indexWithin(bytes, 46, start, end) < 0) return end;
  while (bytes[end - 1] === 48) end--;
  return bytes[end - 1] === 46 ? end - 1 : end;
}

function isSpace(c: number): boolean {
  return c === 32 || c === 9 || c === 10 || c === 13;
}

function trimSpaceEnd(bytes: Uint8Array, start: number, end: number): number {
  while (end > start && isSpace(bytes[end - 1] ?? 0)) end--;
  return end;
}

/** Normalized canonical scalar start/end: trims spaces, strips trailing `.0*`, normalizes `-0` to `0`. */
function normalizedScalarRange(
  bytes: Uint8Array,
  start: number,
  end: number,
  out: Int32Array,
): void {
  if (start < end && isSpace(bytes[start] ?? 0)) start = skipSpaceSync(bytes, start, end);
  end = trimSpaceEnd(bytes, start, end);
  const first = bytes[start] ?? 0;
  if (first === 45 || (first >= 48 && first <= 57)) {
    end = significantEnd(bytes, start, end);
    if (first === 45 && end - start === 2 && bytes[start + 1] === 48) start += 1;
  }
  out[0] = start;
  out[1] = end;
}

function hashScalarBytes(bytes: Uint8Array, start: number, end: number): number {
  let h = 2166136261;
  for (let i = start; i < end; i++) {
    h ^= bytes[i] ?? 0;
    h = Math.imul(h, 16777619);
  }
  return h === 0 ? 1 : h | 0;
}

function equalBytes(
  a: Uint8Array,
  aStart: number,
  b: Uint8Array,
  bStart: number,
  length: number,
): boolean {
  for (let k = 0; k < length; k++) if (a[aStart + k] !== b[bStart + k]) return false;
  return true;
}

/** Compares two canonical JSONB scalar byte ranges; `bEnd` is already trimmed if `bTrimmed`. */
function sameScalarRange(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
  bTrimmed = false,
): boolean {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  aEnd = trimSpaceEnd(a, aStart, aEnd);
  if (!bTrimmed) {
    if (bStart < bEnd && isSpace(b[bStart] ?? 0)) bStart = skipSpaceSync(b, bStart, bEnd);
    bEnd = trimSpaceEnd(b, bStart, bEnd);
  }
  let aKind = a[aStart] ?? 0;
  let bKind = b[bStart] ?? 0;
  if (aKind === 45 || (aKind >= 48 && aKind <= 57)) {
    aEnd = significantEnd(a, aStart, aEnd);
    if (aKind === 45 && aEnd - aStart === 2 && a[aStart + 1] === 48) {
      aStart += 1;
      aKind = 48;
    }
  }
  if (!bTrimmed && (bKind === 45 || (bKind >= 48 && bKind <= 57))) {
    bEnd = significantEnd(b, bStart, bEnd);
    if (bKind === 45 && bEnd - bStart === 2 && b[bStart + 1] === 48) {
      bStart += 1;
      bKind = 48;
    }
  }
  if (aKind !== bKind) return false;
  const length = aEnd - aStart;
  if (length !== bEnd - bStart) return false;
  return equalBytes(a, aStart, b, bStart, length);
}

/** Whether two JSONB byte ranges are identical (same backing slice or equal bytes). */
function sameRawSpan(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
): boolean {
  if (a === b && aStart === bStart && aEnd === bEnd) return true;
  const len = aEnd - aStart;
  if (len !== bEnd - bStart) return false;
  return equalBytes(a, aStart, b, bStart, len);
}

/** Verifies container nesting depth of a canonical JSONB span does not exceed `MAX_COMPARE_DEPTH`. */
function* checkDepthJob(
  bytes: Uint8Array,
  start: number,
  end: number,
  baseDepth: number,
  slice: Slice | null,
): SlicedJob<void> {
  // Each container level needs at least 2 bytes (`[]` or `{}`), so short spans cannot overflow.
  if (end - start < 2 * (MAX_COMPARE_DEPTH - baseDepth + 1)) return;
  let depth = baseDepth;
  let checked = start;
  let i = start;
  while (i < end) {
    const c = bytes[i++] ?? 0;
    if (c === QUOTE) {
      while (i < end) {
        const s = bytes[i++] ?? 0;
        if (s === QUOTE) break;
        if (s === BACKSLASH) i++;
      }
    } else if (c === OPEN_OBJECT || c === OPEN_ARRAY) {
      depth++;
      if (depth > MAX_COMPARE_DEPTH + 1) throw jsonError("stack depth limit exceeded", "54001");
    } else if (c === CLOSE_OBJECT || c === CLOSE_ARRAY) {
      depth--;
    }
    if (slice !== null && i - checked >= INSPECT_CHECK_BYTES) {
      checked = i;
      if (slice.due()) yield;
    }
  }
}

function checkDepthSync(bytes: Uint8Array, start: number, end: number, baseDepth: number): void {
  if (end - start < 2 * (MAX_COMPARE_DEPTH - baseDepth + 1)) return;
  let depth = baseDepth;
  let i = start;
  while (i < end) {
    const c = bytes[i++] ?? 0;
    if (c === QUOTE) {
      while (i < end) {
        const s = bytes[i++] ?? 0;
        if (s === QUOTE) break;
        if (s === BACKSLASH) i++;
      }
    } else if (c === OPEN_OBJECT || c === OPEN_ARRAY) {
      depth++;
      if (depth > MAX_COMPARE_DEPTH + 1) throw jsonError("stack depth limit exceeded", "54001");
    } else if (c === CLOSE_OBJECT || c === CLOSE_ARRAY) {
      depth--;
    }
  }
}

/**
 * Compares two canonical JSONB object keys (quotes included) in JSONB key order:
 * decoded UTF-8 length first, then decoded bytes. Fast path avoids escape decoding when neither
 * key contains a backslash.
 */
function compareCanonicalKey(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  aHasEscape: boolean,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
  bHasEscape: boolean,
): number {
  if (!aHasEscape && !bHasEscape) {
    const diff = aEnd - aStart - (bEnd - bStart);
    if (diff !== 0) return diff;
    for (let k = 1, n = aEnd - aStart - 1; k < n; k++) {
      const d = (a[aStart + k] ?? 0) - (b[bStart + k] ?? 0);
      if (d !== 0) return d;
    }
    return 0;
  }
  return compareKeys(a, aStart, aEnd, b, bStart, bEnd);
}

let arrayHashObserver: (() => void) | null = null;
/** Test seam: invoked once per `ScalarSpanSet` construction (linear array `@>` hash index). */
export function observeJsonbArrayHashForTest(observer: (() => void) | null): void {
  arrayHashObserver = observer;
}

/** Open-chained hash table of normalized JSONB scalar byte slices backed by one `Uint8Array`. */
class ScalarSpanSet {
  readonly #buckets: Int32Array;
  readonly #mask: number;
  readonly #starts: Int32Array;
  readonly #ends: Int32Array;
  readonly #hashes: Int32Array;
  readonly #next: Int32Array;
  size = 0;

  constructor(
    readonly bytes: Uint8Array,
    capacity: number,
  ) {
    arrayHashObserver?.();
    let buckets = 16;
    while (buckets < capacity * 2) buckets <<= 1;
    this.#buckets = new Int32Array(buckets).fill(-1);
    this.#mask = buckets - 1;
    this.#starts = new Int32Array(capacity);
    this.#ends = new Int32Array(capacity);
    this.#hashes = new Int32Array(capacity);
    this.#next = new Int32Array(capacity);
  }

  /** Inserts normalized `[start, end)`; returns its slot index (reusing existing slot on duplicate). */
  addUnique(start: number, end: number): number {
    const h = hashScalarBytes(this.bytes, start, end);
    const bucket = h & this.#mask;
    const len = end - start;
    for (let idx = this.#buckets[bucket] ?? -1; idx !== -1; idx = this.#next[idx] ?? -1) {
      if (
        this.#hashes[idx] === h &&
        (this.#ends[idx] ?? 0) - (this.#starts[idx] ?? 0) === len &&
        equalBytes(this.bytes, this.#starts[idx] ?? 0, this.bytes, start, len)
      ) {
        return idx;
      }
    }
    const idx = this.size++;
    this.#starts[idx] = start;
    this.#ends[idx] = end;
    this.#hashes[idx] = h;
    this.#next[idx] = this.#buckets[bucket] ?? -1;
    this.#buckets[bucket] = idx;
    return idx;
  }

  /** Inserts normalized `[start, end)` without deduplicating (fast build for outer array). */
  add(start: number, end: number): void {
    const h = hashScalarBytes(this.bytes, start, end);
    const bucket = h & this.#mask;
    const idx = this.size++;
    this.#starts[idx] = start;
    this.#ends[idx] = end;
    this.#hashes[idx] = h;
    this.#next[idx] = this.#buckets[bucket] ?? -1;
    this.#buckets[bucket] = idx;
  }

  /** Returns the matching slot index for normalized `other[start..end)`, or -1 if absent. */
  find(other: Uint8Array, start: number, end: number): number {
    const h = hashScalarBytes(other, start, end);
    const bucket = h & this.#mask;
    const len = end - start;
    for (let idx = this.#buckets[bucket] ?? -1; idx !== -1; idx = this.#next[idx] ?? -1) {
      if (
        this.#hashes[idx] === h &&
        (this.#ends[idx] ?? 0) - (this.#starts[idx] ?? 0) === len &&
        equalBytes(this.bytes, this.#starts[idx] ?? 0, other, start, len)
      ) {
        return idx;
      }
    }
    return -1;
  }
}

interface CompiledScalarIndex {
  readonly set: ScalarSpanSet;
  readonly seen: Int32Array;
  stamp: number;
}

type CompiledPattern =
  | {
      readonly kind: "scalar";
      readonly first: number;
      readonly bytes: Uint8Array;
      readonly start: number;
      readonly end: number;
      readonly bytesLen: number;
      readonly hasArray: false;
    }
  | {
      readonly kind: "object";
      readonly entries: readonly CompiledEntry[];
      readonly bytesLen: number;
      readonly hasArray: boolean;
    }
  | {
      readonly kind: "array";
      readonly items: readonly CompiledPattern[];
      /** Deduplicated hash index of scalar elements when `scalarCount >= 2`. */
      readonly scalars: CompiledScalarIndex | null;
      /** Non-scalar items when `scalars !== null`, or all items otherwise. */
      readonly containers: readonly CompiledPattern[];
      readonly bytesLen: number;
      readonly hasArray: true;
    };

interface CompiledEntry {
  readonly bytes: Uint8Array;
  readonly keyStart: number;
  readonly keyEnd: number;
  readonly hasEscape: boolean;
  readonly value: CompiledPattern;
}

const NORM = new Int32Array(2);

/** Precompiles a constant canonical JSONB RHS up to `MAX_COMPILE_DEPTH`; null past that depth. */
function compilePattern(
  bytes: Uint8Array,
  start: number,
  end: number,
  depth: number,
): CompiledPattern | null {
  start = skipSpaceSync(bytes, start, end);
  end = trimSpaceEnd(bytes, start, end);
  const first = bytes[start] ?? 0;
  if (!isContainer(first)) {
    normalizedScalarRange(bytes, start, end, NORM);
    const ns = NORM[0] ?? start;
    const ne = NORM[1] ?? end;
    return {
      kind: "scalar",
      first: bytes[ns] ?? 0,
      bytes,
      start: ns,
      end: ne,
      bytesLen: end - start,
      hasArray: false,
    };
  }
  if (depth >= MAX_COMPILE_DEPTH) return null;
  let at = start + 1;
  if (first === OPEN_OBJECT) {
    const entries: CompiledEntry[] = [];
    let hasArray = false;
    while (at < end) {
      at = skipSpaceSync(bytes, at, end);
      if (at >= end || bytes[at] === CLOSE_OBJECT) break;
      const keyStart = at;
      const keyEnd = skipStringSync(bytes, at, end);
      if (keyEnd < 0) throw new TypeError("Malformed stored JSON");
      at = skipSpaceSync(bytes, keyEnd, end);
      if (bytes[at] !== COLON) throw new TypeError("Malformed stored JSON");
      at = skipSpaceSync(bytes, at + 1, end);
      const vStart = at;
      const vEnd = skipValueSync(bytes, at, end);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      const value = compilePattern(bytes, vStart, vEnd, depth + 1);
      if (value === null) return null;
      if (value.hasArray) hasArray = true;
      entries.push({
        bytes,
        keyStart,
        keyEnd,
        hasEscape: indexWithin(bytes, BACKSLASH, keyStart + 1, keyEnd - 1) >= 0,
        value,
      });
      at = skipSpaceSync(bytes, vEnd, end);
      if (bytes[at] === COMMA) at++;
    }
    return { kind: "object", entries, bytesLen: end - start, hasArray };
  }
  const items: CompiledPattern[] = [];
  let scalarCount = 0;
  while (at < end) {
    at = skipSpaceSync(bytes, at, end);
    if (at >= end || bytes[at] === CLOSE_ARRAY) break;
    const vStart = at;
    const vEnd = skipValueSync(bytes, at, end);
    if (vEnd < 0) throw new TypeError("Malformed stored JSON");
    const item = compilePattern(bytes, vStart, vEnd, depth + 1);
    if (item === null) return null;
    items.push(item);
    if (item.kind === "scalar") scalarCount++;
    at = skipSpaceSync(bytes, vEnd, end);
    if (bytes[at] === COMMA) at++;
  }
  let scalars: CompiledScalarIndex | null = null;
  let containers: CompiledPattern[] = [];
  // Constant RHS patterns are compiled once per batch, so hashing >= 2 scalars turns
  // every row into a single O(n) pass over the outer array.
  if (scalarCount >= 2) {
    const set = new ScalarSpanSet(bytes, scalarCount);
    for (const item of items) {
      if (item.kind === "scalar") set.addUnique(item.start, item.end);
      else containers.push(item);
    }
    scalars = { set, seen: new Int32Array(set.size), stamp: 0 };
  } else {
    containers = items;
  }
  return { kind: "array", items, scalars, containers, bytesLen: end - start, hasArray: true };
}

/**
 * Fast synchronous check whether canonical JSONB array `a[aStart..aEnd)` (starting at `[`)
 * contains the normalized scalar `wanted`, avoiding per-element recursion and `skipValueSync`
 * calls on plain numbers, strings, booleans, and null. Stops at the array's closing `]`, so
 * `aEnd` may safely be an enclosing container's end.
 */
function arrayContainsScalarSync(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  wanted: Extract<CompiledPattern, { kind: "scalar" }>,
): boolean {
  const b = wanted.bytes;
  const bStart = wanted.start;
  const bEnd = wanted.end;
  const bLen = bEnd - bStart;
  const bFirst = wanted.first;
  let at = aStart + 1;
  if (bFirst === 45 || (bFirst >= 48 && bFirst <= 57)) {
    while (at < aEnd) {
      let c = a[at] ?? CLOSE_ARRAY;
      if (c === 32 || c === 9 || c === 10 || c === 13) {
        at++;
        continue;
      }
      if (c === CLOSE_ARRAY) return false;
      if (c === 45 || (c >= 48 && c <= 57)) {
        let p = at + 1;
        let hasDot = false;
        while (p < aEnd) {
          const ch = a[p] ?? 0;
          if (ch === COMMA || ch === CLOSE_ARRAY || ch === 32 || ch === 9 || ch === 10 || ch === 13)
            break;
          if (ch === 46) hasDot = true;
          p++;
        }
        if (!hasDot && !(c === 45 && p - at === 2 && a[at + 1] === 48)) {
          if (c === bFirst && p - at === bLen && equalBytes(a, at + 1, b, bStart + 1, bLen - 1))
            return true;
        } else if (sameScalarRange(a, at, p, b, bStart, bEnd, true)) {
          return true;
        }
        at = p;
      } else if (c === QUOTE) {
        at = skipStringSync(a, at, aEnd);
        if (at < 0) throw new TypeError("Malformed stored JSON");
      } else if (c === OPEN_OBJECT || c === OPEN_ARRAY) {
        at = skipValueSync(a, at, aEnd);
        if (at < 0) throw new TypeError("Malformed stored JSON");
      } else {
        at++;
        while (at < aEnd) {
          c = a[at] ?? 0;
          if (c === COMMA || c === CLOSE_ARRAY || c === 32 || c === 9 || c === 10 || c === 13)
            break;
          at++;
        }
      }
      if (a[at] === COMMA) {
        at++;
        if (a[at] === 32) at++;
      } else {
        while (at < aEnd && isSpace(a[at] ?? 0)) at++;
        if (a[at] === COMMA) at++;
      }
    }
    return false;
  }
  if (bFirst === QUOTE) {
    while (at < aEnd) {
      let c = a[at] ?? CLOSE_ARRAY;
      if (c === 32 || c === 9 || c === 10 || c === 13) {
        at++;
        continue;
      }
      if (c === CLOSE_ARRAY) return false;
      if (c === QUOTE) {
        const vEnd = skipStringSync(a, at, aEnd);
        if (vEnd < 0) throw new TypeError("Malformed stored JSON");
        if (vEnd - at === bLen && equalBytes(a, at + 1, b, bStart + 1, bLen - 2)) return true;
        at = vEnd;
      } else if (c === OPEN_OBJECT || c === OPEN_ARRAY) {
        at = skipValueSync(a, at, aEnd);
        if (at < 0) throw new TypeError("Malformed stored JSON");
      } else {
        at++;
        while (at < aEnd) {
          c = a[at] ?? 0;
          if (c === COMMA || c === CLOSE_ARRAY || c === 32 || c === 9 || c === 10 || c === 13)
            break;
          at++;
        }
      }
      if (a[at] === COMMA) {
        at++;
        if (a[at] === 32) at++;
      } else {
        while (at < aEnd && isSpace(a[at] ?? 0)) at++;
        if (a[at] === COMMA) at++;
      }
    }
    return false;
  }
  while (at < aEnd) {
    let c = a[at] ?? CLOSE_ARRAY;
    if (c === 32 || c === 9 || c === 10 || c === 13) {
      at++;
      continue;
    }
    if (c === CLOSE_ARRAY) return false;
    if (c === bFirst) {
      const vEnd = skipValueSync(a, at, aEnd);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      if (vEnd - at === bLen && equalBytes(a, at, b, bStart, bLen)) return true;
      at = vEnd;
    } else if (c === QUOTE) {
      at = skipStringSync(a, at, aEnd);
      if (at < 0) throw new TypeError("Malformed stored JSON");
    } else if (c === OPEN_OBJECT || c === OPEN_ARRAY) {
      at = skipValueSync(a, at, aEnd);
      if (at < 0) throw new TypeError("Malformed stored JSON");
    } else {
      at++;
      while (at < aEnd) {
        c = a[at] ?? 0;
        if (c === COMMA || c === CLOSE_ARRAY || c === 32 || c === 9 || c === 10 || c === 13) break;
        at++;
      }
    }
    if (a[at] === COMMA) {
      at++;
      if (a[at] === 32) at++;
    } else {
      while (at < aEnd && isSpace(a[at] ?? 0)) at++;
      if (a[at] === COMMA) at++;
    }
  }
  return false;
}

/** Zero-allocation containment check against a precompiled constant RHS (synchronous for small values). */
function containsCompiledValue(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  pattern: CompiledPattern,
  depth: number,
): boolean {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  const aFirst = a[aStart] ?? 0;
  if (depth === 0 && aFirst === OPEN_ARRAY && pattern.kind === "scalar") {
    return arrayContainsScalarSync(a, aStart, aEnd, pattern);
  }
  if (pattern.kind === "scalar") {
    if (isContainer(aFirst)) return false;
    return sameScalarRange(a, aStart, aEnd, pattern.bytes, pattern.start, pattern.end, true);
  }
  if (pattern.kind === "object") {
    if (aFirst !== OPEN_OBJECT) return false;
    const entries = pattern.entries;
    const n = entries.length;
    if (n === 0) return true;
    let ei = 0;
    let entry = entries[0];
    if (entry === undefined) return true;
    let bBytes = entry.bytes;
    let bkStart = entry.keyStart;
    let bkEnd = entry.keyEnd;
    let bkLen = bkEnd - bkStart;
    let bHasEscape = entry.hasEscape;
    let at = aStart + 1;
    while (at < aEnd) {
      let c = a[at] ?? CLOSE_OBJECT;
      if (c === 32 || c === 9 || c === 10 || c === 13) {
        at++;
        continue;
      }
      if (c === CLOSE_OBJECT) return false;
      if (c !== QUOTE) throw new TypeError("Malformed stored JSON");
      const kStart = at;
      let p = at + 1;
      let aHasEscape = false;
      while (p < aEnd) {
        c = a[p++] ?? 0;
        if (c === QUOTE) break;
        if (c === BACKSLASH) {
          aHasEscape = true;
          p++;
        }
      }
      const kEnd = p;
      let cmp: number;
      if (!aHasEscape && !bHasEscape) {
        const diff = kEnd - kStart - bkLen;
        if (diff !== 0) cmp = diff;
        else {
          cmp = 0;
          for (let k = 1, m = bkLen - 1; k < m; k++) {
            const d = (a[kStart + k] ?? 0) - (bBytes[bkStart + k] ?? 0);
            if (d !== 0) {
              cmp = d;
              break;
            }
          }
        }
      } else {
        cmp = compareKeys(a, kStart, kEnd, bBytes, bkStart, bkEnd);
      }
      // Both objects' keys are in canonical order: once outer passes inner, inner cannot match.
      if (cmp > 0) return false;
      // Canonical JSONB uses ": " (58, 32); fall back to space skipping otherwise.
      if (a[kEnd] === COLON && a[kEnd + 1] === 32) {
        at = kEnd + 2;
      } else {
        at = kEnd;
        while (at < aEnd && a[at] !== COLON) at++;
        at++;
        while (at < aEnd && isSpace(a[at] ?? 0)) at++;
      }
      const vStart = at;
      if (cmp === 0 && ei + 1 === n) {
        const val = entry.value;
        if (
          val.kind === "array" &&
          val.scalars === null &&
          val.items.length === 1 &&
          val.items[0]?.kind === "scalar"
        ) {
          return a[vStart] === OPEN_ARRAY && arrayContainsScalarSync(a, vStart, aEnd, val.items[0]);
        }
      }
      const vEnd = skipValueSync(a, at, aEnd);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      if (cmp === 0) {
        const val = entry.value;
        if (val.kind === "scalar") {
          const vf = a[vStart] ?? 0;
          if (isContainer(vf)) return false;
          if (!sameScalarRange(a, vStart, vEnd, val.bytes, val.start, val.end, true)) return false;
        } else if (!containsCompiledValue(a, vStart, vEnd, val, depth + 1)) {
          return false;
        }
        if (++ei === n) return true;
        entry = entries[ei];
        if (entry === undefined) return true;
        bBytes = entry.bytes;
        bkStart = entry.keyStart;
        bkEnd = entry.keyEnd;
        bkLen = bkEnd - bkStart;
        bHasEscape = entry.hasEscape;
      }
      if (a[vEnd] === COMMA && a[vEnd + 1] === 32) {
        at = vEnd + 2;
      } else {
        at = vEnd;
        while (at < aEnd && isSpace(a[at] ?? 0)) at++;
        if (a[at] === COMMA) at++;
      }
    }
    return false;
  }
  if (aFirst !== OPEN_ARRAY) return false;
  if (pattern.scalars !== null) {
    const { set, seen } = pattern.scalars;
    let stamp = ++pattern.scalars.stamp;
    if (stamp >= 0x7fff_fff0) {
      seen.fill(0);
      stamp = pattern.scalars.stamp = 1;
    }
    const wantContainers = pattern.containers;
    const needContainers = wantContainers.length > 0;
    const contStarts: number[] = [];
    const contEnds: number[] = [];
    let matched = 0;
    const totalScalars = set.size;
    let at = aStart + 1;
    while (at < aEnd) {
      const c = a[at] ?? CLOSE_ARRAY;
      if (isSpace(c)) {
        at++;
        continue;
      }
      if (c === CLOSE_ARRAY) break;
      const vStart = at;
      const vEnd = skipValueSync(a, at, aEnd);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      if (!isContainer(c)) {
        normalizedScalarRange(a, vStart, vEnd, NORM);
        const slot = set.find(a, NORM[0] ?? vStart, NORM[1] ?? vEnd);
        if (slot !== -1 && seen[slot] !== stamp) {
          seen[slot] = stamp;
          if (++matched === totalScalars && !needContainers) return true;
        }
      } else if (needContainers) {
        contStarts.push(vStart);
        contEnds.push(vEnd);
      }
      at = vEnd;
      while (at < aEnd && isSpace(a[at] ?? 0)) at++;
      if (a[at] === COMMA) at++;
    }
    if (matched < totalScalars) return false;
    for (const wanted of wantContainers) {
      let found = false;
      for (let i = 0; i < contStarts.length; i++) {
        if (containsCompiledValue(a, contStarts[i] ?? 0, contEnds[i] ?? 0, wanted, depth + 1)) {
          found = true;
          break;
        }
      }
      if (!found) return false;
    }
    return true;
  }
  for (const wanted of pattern.items) {
    if (wanted.kind === "scalar") {
      if (!arrayContainsScalarSync(a, aStart, aEnd, wanted)) return false;
      continue;
    }
    let found = false;
    let at = aStart + 1;
    while (at < aEnd) {
      const c = a[at] ?? CLOSE_ARRAY;
      if (isSpace(c)) {
        at++;
        continue;
      }
      if (c === CLOSE_ARRAY) break;
      const vStart = at;
      const vEnd = skipValueSync(a, at, aEnd);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      if (containsCompiledValue(a, vStart, vEnd, wanted, depth + 1)) {
        found = true;
        break;
      }
      at = vEnd;
      while (at < aEnd && isSpace(a[at] ?? 0)) at++;
      if (a[at] === COMMA) at++;
    }
    if (!found) return false;
  }
  return true;
}

/** Yielding variant of `containsCompiledValue` for large constant-RHS arrays/objects. */
function* containsCompiledJob(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  pattern: CompiledPattern,
  depth: number,
  slice: Slice | null,
): SlicedJob<boolean> {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  const aFirst = a[aStart] ?? 0;
  if (depth === 0 && aFirst === OPEN_ARRAY && pattern.kind === "scalar") {
    let at = aStart + 1;
    let checked = at;
    while (at < aEnd) {
      const c = a[at] ?? CLOSE_ARRAY;
      if (isSpace(c)) {
        at++;
        continue;
      }
      if (c === CLOSE_ARRAY) return false;
      const vStart = at;
      const vEnd = skipValueSync(a, at, aEnd);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      if (
        !isContainer(c) &&
        sameScalarRange(a, vStart, vEnd, pattern.bytes, pattern.start, pattern.end, true)
      )
        return true;
      at = vEnd;
      while (at < aEnd && isSpace(a[at] ?? 0)) at++;
      if (a[at] === COMMA) at++;
      if (slice !== null && at - checked >= INSPECT_CHECK_BYTES) {
        checked = at;
        if (slice.due()) yield;
      }
    }
    return false;
  }
  const aLen = aEnd - aStart;
  if (
    slice === null ||
    (aLen < INSPECT_CHECK_BYTES &&
      pattern.bytesLen < INSPECT_CHECK_BYTES &&
      (!pattern.hasArray || aLen * pattern.bytesLen < 65_536))
  ) {
    return containsCompiledValue(a, aStart, aEnd, pattern, depth);
  }
  if (pattern.kind === "scalar") {
    if (isContainer(aFirst)) return false;
    return sameScalarRange(a, aStart, aEnd, pattern.bytes, pattern.start, pattern.end, true);
  }
  if (pattern.kind === "object") {
    if (aFirst !== OPEN_OBJECT) return false;
    const entries = pattern.entries;
    const n = entries.length;
    if (n === 0) return true;
    let ei = 0;
    let entry = entries[0];
    if (entry === undefined) return true;
    let bBytes = entry.bytes;
    let bkStart = entry.keyStart;
    let bkEnd = entry.keyEnd;
    let bkLen = bkEnd - bkStart;
    let bHasEscape = entry.hasEscape;
    let at = aStart + 1;
    let checked = at;
    while (at < aEnd) {
      let c = a[at] ?? CLOSE_OBJECT;
      if (c === 32 || c === 9 || c === 10 || c === 13) {
        at++;
        continue;
      }
      if (c === CLOSE_OBJECT) return false;
      if (c !== QUOTE) throw new TypeError("Malformed stored JSON");
      const kStart = at;
      let p = at + 1;
      let aHasEscape = false;
      while (p < aEnd) {
        c = a[p++] ?? 0;
        if (c === QUOTE) break;
        if (c === BACKSLASH) {
          aHasEscape = true;
          p++;
        }
      }
      const kEnd = p;
      let cmp: number;
      if (!aHasEscape && !bHasEscape) {
        const diff = kEnd - kStart - bkLen;
        if (diff !== 0) cmp = diff;
        else {
          cmp = 0;
          for (let k = 1, m = bkLen - 1; k < m; k++) {
            const d = (a[kStart + k] ?? 0) - (bBytes[bkStart + k] ?? 0);
            if (d !== 0) {
              cmp = d;
              break;
            }
          }
        }
      } else {
        cmp = compareKeys(a, kStart, kEnd, bBytes, bkStart, bkEnd);
      }
      if (cmp > 0) return false;
      if (a[kEnd] === COLON && a[kEnd + 1] === 32) {
        at = kEnd + 2;
      } else {
        at = kEnd;
        while (at < aEnd && a[at] !== COLON) at++;
        at++;
        while (at < aEnd && isSpace(a[at] ?? 0)) at++;
      }
      const vStart = at;
      const vEnd = skipValueSync(a, at, aEnd);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      if (cmp === 0) {
        const val = entry.value;
        if (val.kind === "scalar") {
          const vf = a[vStart] ?? 0;
          if (isContainer(vf)) return false;
          if (!sameScalarRange(a, vStart, vEnd, val.bytes, val.start, val.end, true)) return false;
        } else if (!(yield* containsCompiledJob(a, vStart, vEnd, val, depth + 1, slice))) {
          return false;
        }
        if (++ei === n) return true;
        entry = entries[ei];
        if (entry === undefined) return true;
        bBytes = entry.bytes;
        bkStart = entry.keyStart;
        bkEnd = entry.keyEnd;
        bkLen = bkEnd - bkStart;
        bHasEscape = entry.hasEscape;
      }
      if (a[vEnd] === COMMA && a[vEnd + 1] === 32) {
        at = vEnd + 2;
      } else {
        at = vEnd;
        while (at < aEnd && isSpace(a[at] ?? 0)) at++;
        if (a[at] === COMMA) at++;
      }
      if (at - checked >= INSPECT_CHECK_BYTES) {
        checked = at;
        if (slice.due()) yield;
      }
    }
    return false;
  }
  if (aFirst !== OPEN_ARRAY) return false;
  if (pattern.scalars !== null) {
    const { set, seen } = pattern.scalars;
    let stamp = ++pattern.scalars.stamp;
    if (stamp >= 0x7fff_fff0) {
      seen.fill(0);
      stamp = pattern.scalars.stamp = 1;
    }
    const wantContainers = pattern.containers;
    const needContainers = wantContainers.length > 0;
    const contStarts: number[] = [];
    const contEnds: number[] = [];
    let matched = 0;
    const totalScalars = set.size;
    let at = aStart + 1;
    let checked = at;
    while (at < aEnd) {
      const c = a[at] ?? CLOSE_ARRAY;
      if (isSpace(c)) {
        at++;
        continue;
      }
      if (c === CLOSE_ARRAY) break;
      const vStart = at;
      const vEnd = skipValueSync(a, at, aEnd);
      if (vEnd < 0) throw new TypeError("Malformed stored JSON");
      if (!isContainer(c)) {
        normalizedScalarRange(a, vStart, vEnd, NORM);
        const slot = set.find(a, NORM[0] ?? vStart, NORM[1] ?? vEnd);
        if (slot !== -1 && seen[slot] !== stamp) {
          seen[slot] = stamp;
          if (++matched === totalScalars && !needContainers) return true;
        }
      } else if (needContainers) {
        contStarts.push(vStart);
        contEnds.push(vEnd);
      }
      at = vEnd;
      while (at < aEnd && isSpace(a[at] ?? 0)) at++;
      if (a[at] === COMMA) at++;
      if (at - checked >= INSPECT_CHECK_BYTES) {
        checked = at;
        if (slice.due()) yield;
      }
    }
    if (matched < totalScalars) return false;
    for (const wanted of wantContainers) {
      let found = false;
      for (let i = 0; i < contStarts.length; i++) {
        if (
          yield* containsCompiledJob(
            a,
            contStarts[i] ?? 0,
            contEnds[i] ?? 0,
            wanted,
            depth + 1,
            slice,
          )
        ) {
          found = true;
          break;
        }
        if ((i & 31) === 31 && slice.due()) yield;
      }
      if (!found) return false;
      if (slice.due()) yield;
    }
    return true;
  }
  // Container-only or single-scalar array: split outer array once, then match each item cooperatively.
  const aScalarStarts: number[] = [];
  const aScalarEnds: number[] = [];
  const aContStarts: number[] = [];
  const aContEnds: number[] = [];
  yield* splitArrayElementsJob(
    a,
    aStart,
    aEnd,
    aScalarStarts,
    aScalarEnds,
    aContStarts,
    aContEnds,
    slice,
  );
  for (const wanted of pattern.items) {
    let found = false;
    if (wanted.kind === "scalar") {
      for (let i = 0; i < aScalarStarts.length; i++) {
        if (
          sameScalarRange(
            a,
            aScalarStarts[i] ?? 0,
            aScalarEnds[i] ?? 0,
            wanted.bytes,
            wanted.start,
            wanted.end,
            true,
          )
        ) {
          found = true;
          break;
        }
        if ((i & 127) === 127 && slice.due()) yield;
      }
    } else {
      for (let i = 0; i < aContStarts.length; i++) {
        if (
          yield* containsCompiledJob(
            a,
            aContStarts[i] ?? 0,
            aContEnds[i] ?? 0,
            wanted,
            depth + 1,
            slice,
          )
        ) {
          found = true;
          break;
        }
        if ((i & 31) === 31 && slice.due()) yield;
      }
    }
    if (!found) return false;
    if (slice.due()) yield;
  }
  return true;
}

/** Collects an array's element spans (split into normalized scalars and containers) in one pass. */
function* splitArrayElementsJob(
  bytes: Uint8Array,
  start: number,
  end: number,
  scalarStarts: number[],
  scalarEnds: number[],
  contStarts: number[],
  contEnds: number[],
  slice: Slice | null,
): SlicedJob<void> {
  let at = start + 1;
  let checked = at;
  while (at < end) {
    const c = bytes[at] ?? CLOSE_ARRAY;
    if (isSpace(c)) {
      at++;
      continue;
    }
    if (c === CLOSE_ARRAY) break;
    const vStart = at;
    const vEnd = skipValueSync(bytes, at, end);
    if (vEnd < 0) throw new TypeError("Malformed stored JSON");
    if (isContainer(c)) {
      contStarts.push(vStart);
      contEnds.push(vEnd);
    } else {
      normalizedScalarRange(bytes, vStart, vEnd, NORM);
      scalarStarts.push(NORM[0] ?? vStart);
      scalarEnds.push(NORM[1] ?? vEnd);
    }
    at = vEnd;
    while (at < end && isSpace(bytes[at] ?? 0)) at++;
    if (bytes[at] === COMMA) at++;
    if (slice !== null && at - checked >= INSPECT_CHECK_BYTES) {
      checked = at;
      if (slice.due()) yield;
    }
  }
}

function splitArrayElementsSync(
  bytes: Uint8Array,
  start: number,
  end: number,
  scalarStarts: number[],
  scalarEnds: number[],
  contStarts: number[],
  contEnds: number[],
): void {
  let at = start + 1;
  while (at < end) {
    const c = bytes[at] ?? CLOSE_ARRAY;
    if (isSpace(c)) {
      at++;
      continue;
    }
    if (c === CLOSE_ARRAY) break;
    const vStart = at;
    const vEnd = skipValueSync(bytes, at, end);
    if (vEnd < 0) throw new TypeError("Malformed stored JSON");
    if (isContainer(c)) {
      contStarts.push(vStart);
      contEnds.push(vEnd);
    } else {
      normalizedScalarRange(bytes, vStart, vEnd, NORM);
      scalarStarts.push(NORM[0] ?? vStart);
      scalarEnds.push(NORM[1] ?? vEnd);
    }
    at = vEnd;
    while (at < end && isSpace(bytes[at] ?? 0)) at++;
    if (bytes[at] === COMMA) at++;
  }
}

/** Synchronous containment check for non-constant or deeply nested small RHS values (< 16 KiB). */
function containsValueRangeSync(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
  depth: number,
): boolean {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  if (bStart < bEnd && isSpace(b[bStart] ?? 0)) bStart = skipSpaceSync(b, bStart, bEnd);
  aEnd = trimSpaceEnd(a, aStart, aEnd);
  bEnd = trimSpaceEnd(b, bStart, bEnd);
  const kind = b[bStart] ?? 0;
  if (!isContainer(kind))
    return !isContainer(a[aStart] ?? 0) && sameScalarRange(a, aStart, aEnd, b, bStart, bEnd);
  if (a[aStart] !== kind) return false;
  if (depth > MAX_COMPARE_DEPTH) throw jsonError("stack depth limit exceeded", "54001");
  if (sameRawSpan(a, aStart, aEnd, b, bStart, bEnd)) {
    checkDepthSync(a, aStart, aEnd, depth);
    return true;
  }
  let bi = bStart + 1;
  if (kind === OPEN_OBJECT) {
    let ai = aStart + 1;
    while (bi < bEnd) {
      let c = b[bi] ?? CLOSE_OBJECT;
      if (c === 32 || c === 9 || c === 10 || c === 13) {
        bi++;
        continue;
      }
      if (c === CLOSE_OBJECT) return true;
      const bkStart = bi;
      let bp = bi + 1;
      let bHasEscape = false;
      while (bp < bEnd) {
        c = b[bp++] ?? 0;
        if (c === QUOTE) break;
        if (c === BACKSLASH) {
          bHasEscape = true;
          bp++;
        }
      }
      const bkEnd = bp;
      if (b[bkEnd] === COLON && b[bkEnd + 1] === 32) {
        bi = bkEnd + 2;
      } else {
        bi = bkEnd;
        while (bi < bEnd && b[bi] !== COLON) bi++;
        bi++;
        while (bi < bEnd && isSpace(b[bi] ?? 0)) bi++;
      }
      const bvStart = bi;
      const bvEnd = skipValueSync(b, bi, bEnd);
      if (bvEnd < 0) throw new TypeError("Malformed stored JSON");
      let matched = false;
      while (ai < aEnd) {
        let ac = a[ai] ?? CLOSE_OBJECT;
        if (ac === 32 || ac === 9 || ac === 10 || ac === 13) {
          ai++;
          continue;
        }
        if (ac === CLOSE_OBJECT) return false;
        const akStart = ai;
        let ap = ai + 1;
        let aHasEscape = false;
        while (ap < aEnd) {
          ac = a[ap++] ?? 0;
          if (ac === QUOTE) break;
          if (ac === BACKSLASH) {
            aHasEscape = true;
            ap++;
          }
        }
        const akEnd = ap;
        const cmp = compareCanonicalKey(
          a,
          akStart,
          akEnd,
          aHasEscape,
          b,
          bkStart,
          bkEnd,
          bHasEscape,
        );
        if (cmp > 0) return false;
        if (a[akEnd] === COLON && a[akEnd + 1] === 32) {
          ai = akEnd + 2;
        } else {
          ai = akEnd;
          while (ai < aEnd && a[ai] !== COLON) ai++;
          ai++;
          while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
        }
        const avStart = ai;
        const avEnd = skipValueSync(a, ai, aEnd);
        if (avEnd < 0) throw new TypeError("Malformed stored JSON");
        if (a[avEnd] === COMMA && a[avEnd + 1] === 32) {
          ai = avEnd + 2;
        } else {
          ai = avEnd;
          while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
          if (a[ai] === COMMA) ai++;
        }
        if (cmp === 0) {
          if (!containsValueRangeSync(a, avStart, avEnd, b, bvStart, bvEnd, depth + 1))
            return false;
          matched = true;
          break;
        }
      }
      if (!matched) return false;
      if (b[bvEnd] === COMMA && b[bvEnd + 1] === 32) {
        bi = bvEnd + 2;
      } else {
        bi = bvEnd;
        while (bi < bEnd && isSpace(b[bi] ?? 0)) bi++;
        if (b[bi] === COMMA) bi++;
      }
    }
    return true;
  }
  // Array containment: hash outer scalars when both arrays are non-trivial.
  if (aEnd - aStart >= 32 && bEnd - bStart >= 32) {
    const aScalarStarts: number[] = [];
    const aScalarEnds: number[] = [];
    const aContStarts: number[] = [];
    const aContEnds: number[] = [];
    splitArrayElementsSync(a, aStart, aEnd, aScalarStarts, aScalarEnds, aContStarts, aContEnds);
    const scalarSet = aScalarStarts.length > 0 ? new ScalarSpanSet(a, aScalarStarts.length) : null;
    if (scalarSet !== null) {
      for (let i = 0; i < aScalarStarts.length; i++)
        scalarSet.add(aScalarStarts[i] ?? 0, aScalarEnds[i] ?? 0);
    }
    while (bi < bEnd) {
      const c = b[bi] ?? CLOSE_ARRAY;
      if (isSpace(c)) {
        bi++;
        continue;
      }
      if (c === CLOSE_ARRAY) return true;
      const bvStart = bi;
      const bvEnd = skipValueSync(b, bi, bEnd);
      if (bvEnd < 0) throw new TypeError("Malformed stored JSON");
      if (!isContainer(c)) {
        if (scalarSet === null) return false;
        normalizedScalarRange(b, bvStart, bvEnd, NORM);
        if (scalarSet.find(b, NORM[0] ?? bvStart, NORM[1] ?? bvEnd) === -1) return false;
      } else {
        let found = false;
        for (let i = 0; i < aContStarts.length; i++) {
          if (
            containsValueRangeSync(
              a,
              aContStarts[i] ?? 0,
              aContEnds[i] ?? 0,
              b,
              bvStart,
              bvEnd,
              depth + 1,
            )
          ) {
            found = true;
            break;
          }
        }
        if (!found) return false;
      }
      bi = bvEnd;
      while (bi < bEnd && isSpace(b[bi] ?? 0)) bi++;
      if (b[bi] === COMMA) bi++;
    }
    return true;
  }
  while (bi < bEnd) {
    bi = skipSpaceSync(b, bi, bEnd);
    if (bi >= bEnd || b[bi] === CLOSE_ARRAY) return true;
    const bvStart = bi;
    const bvEnd = skipValueSync(b, bi, bEnd);
    if (bvEnd < 0) throw new TypeError("Malformed stored JSON");
    let found = false;
    let ai = aStart + 1;
    while (ai < aEnd) {
      const c = a[ai] ?? CLOSE_ARRAY;
      if (isSpace(c)) {
        ai++;
        continue;
      }
      if (c === CLOSE_ARRAY) break;
      const avStart = ai;
      const avEnd = skipValueSync(a, ai, aEnd);
      if (avEnd < 0) throw new TypeError("Malformed stored JSON");
      if (containsValueRangeSync(a, avStart, avEnd, b, bvStart, bvEnd, depth + 1)) {
        found = true;
        break;
      }
      ai = avEnd;
      while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
      if (a[ai] === COMMA) ai++;
    }
    if (!found) return false;
    bi = skipSpaceSync(b, bvEnd, bEnd);
    if (b[bi] === COMMA) bi++;
  }
  return true;
}

/** Yielding containment check for large dynamic JSONB values (>= `INSPECT_CHECK_BYTES`). */
function* containsValueRangeJob(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
  depth: number,
  slice: Slice | null,
): SlicedJob<boolean> {
  const aLen = aEnd - aStart;
  const bLen = bEnd - bStart;
  if (
    slice === null ||
    (aLen < INSPECT_CHECK_BYTES && bLen < INSPECT_CHECK_BYTES && aLen * bLen < 65_536)
  ) {
    return containsValueRangeSync(a, aStart, aEnd, b, bStart, bEnd, depth);
  }
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  if (bStart < bEnd && isSpace(b[bStart] ?? 0)) bStart = skipSpaceSync(b, bStart, bEnd);
  aEnd = trimSpaceEnd(a, aStart, aEnd);
  bEnd = trimSpaceEnd(b, bStart, bEnd);
  const kind = b[bStart] ?? 0;
  if (!isContainer(kind))
    return !isContainer(a[aStart] ?? 0) && sameScalarRange(a, aStart, aEnd, b, bStart, bEnd);
  if (a[aStart] !== kind) return false;
  if (depth > MAX_COMPARE_DEPTH) throw jsonError("stack depth limit exceeded", "54001");
  if (sameRawSpan(a, aStart, aEnd, b, bStart, bEnd)) {
    yield* checkDepthJob(a, aStart, aEnd, depth, slice);
    return true;
  }
  let bi = bStart + 1;
  if (kind === OPEN_OBJECT) {
    let ai = aStart + 1;
    let checkedA = ai;
    let checkedB = bi;
    while (bi < bEnd) {
      let c = b[bi] ?? CLOSE_OBJECT;
      if (c === 32 || c === 9 || c === 10 || c === 13) {
        bi++;
        continue;
      }
      if (c === CLOSE_OBJECT) return true;
      const bkStart = bi;
      let bp = bi + 1;
      let bHasEscape = false;
      while (bp < bEnd) {
        c = b[bp++] ?? 0;
        if (c === QUOTE) break;
        if (c === BACKSLASH) {
          bHasEscape = true;
          bp++;
        }
      }
      const bkEnd = bp;
      if (b[bkEnd] === COLON && b[bkEnd + 1] === 32) {
        bi = bkEnd + 2;
      } else {
        bi = bkEnd;
        while (bi < bEnd && b[bi] !== COLON) bi++;
        bi++;
        while (bi < bEnd && isSpace(b[bi] ?? 0)) bi++;
      }
      const bvStart = bi;
      const bvEnd = skipValueSync(b, bi, bEnd);
      if (bvEnd < 0) throw new TypeError("Malformed stored JSON");
      let matched = false;
      while (ai < aEnd) {
        let ac = a[ai] ?? CLOSE_OBJECT;
        if (ac === 32 || ac === 9 || ac === 10 || ac === 13) {
          ai++;
          continue;
        }
        if (ac === CLOSE_OBJECT) return false;
        const akStart = ai;
        let ap = ai + 1;
        let aHasEscape = false;
        while (ap < aEnd) {
          ac = a[ap++] ?? 0;
          if (ac === QUOTE) break;
          if (ac === BACKSLASH) {
            aHasEscape = true;
            ap++;
          }
        }
        const akEnd = ap;
        const cmp = compareCanonicalKey(
          a,
          akStart,
          akEnd,
          aHasEscape,
          b,
          bkStart,
          bkEnd,
          bHasEscape,
        );
        if (cmp > 0) return false;
        if (a[akEnd] === COLON && a[akEnd + 1] === 32) {
          ai = akEnd + 2;
        } else {
          ai = akEnd;
          while (ai < aEnd && a[ai] !== COLON) ai++;
          ai++;
          while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
        }
        const avStart = ai;
        const avEnd = skipValueSync(a, ai, aEnd);
        if (avEnd < 0) throw new TypeError("Malformed stored JSON");
        if (a[avEnd] === COMMA && a[avEnd + 1] === 32) {
          ai = avEnd + 2;
        } else {
          ai = avEnd;
          while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
          if (a[ai] === COMMA) ai++;
        }
        if (cmp === 0) {
          if (
            !(yield* containsValueRangeJob(a, avStart, avEnd, b, bvStart, bvEnd, depth + 1, slice))
          )
            return false;
          matched = true;
          break;
        }
        if (ai - checkedA >= INSPECT_CHECK_BYTES) {
          checkedA = ai;
          if (slice.due()) yield;
        }
      }
      if (!matched) return false;
      if (b[bvEnd] === COMMA && b[bvEnd + 1] === 32) {
        bi = bvEnd + 2;
      } else {
        bi = bvEnd;
        while (bi < bEnd && isSpace(b[bi] ?? 0)) bi++;
        if (b[bi] === COMMA) bi++;
      }
      if (bi - checkedB >= INSPECT_CHECK_BYTES || ai - checkedA >= INSPECT_CHECK_BYTES) {
        checkedB = bi;
        checkedA = ai;
        if (slice.due()) yield;
      }
    }
    return true;
  }
  // Large array containment: build O(n) scalar hash set and probe O(m) with cooperative yields.
  const aScalarStarts: number[] = [];
  const aScalarEnds: number[] = [];
  const aContStarts: number[] = [];
  const aContEnds: number[] = [];
  yield* splitArrayElementsJob(
    a,
    aStart,
    aEnd,
    aScalarStarts,
    aScalarEnds,
    aContStarts,
    aContEnds,
    slice,
  );
  const scalarSet = aScalarStarts.length > 0 ? new ScalarSpanSet(a, aScalarStarts.length) : null;
  if (scalarSet !== null) {
    for (let i = 0; i < aScalarStarts.length; i++) {
      scalarSet.add(aScalarStarts[i] ?? 0, aScalarEnds[i] ?? 0);
      if ((i & 511) === 511 && slice.due()) yield;
    }
  }
  let checked = bi;
  while (bi < bEnd) {
    const c = b[bi] ?? CLOSE_ARRAY;
    if (isSpace(c)) {
      bi++;
      continue;
    }
    if (c === CLOSE_ARRAY) return true;
    const bvStart = bi;
    const bvEnd = skipValueSync(b, bi, bEnd);
    if (bvEnd < 0) throw new TypeError("Malformed stored JSON");
    if (!isContainer(c)) {
      if (scalarSet === null) return false;
      normalizedScalarRange(b, bvStart, bvEnd, NORM);
      if (scalarSet.find(b, NORM[0] ?? bvStart, NORM[1] ?? bvEnd) === -1) return false;
    } else {
      let found = false;
      for (let i = 0; i < aContStarts.length; i++) {
        if (
          yield* containsValueRangeJob(
            a,
            aContStarts[i] ?? 0,
            aContEnds[i] ?? 0,
            b,
            bvStart,
            bvEnd,
            depth + 1,
            slice,
          )
        ) {
          found = true;
          break;
        }
        if ((i & 31) === 31 && slice.due()) yield;
      }
      if (!found) return false;
      if (slice.due()) yield;
    }
    bi = bvEnd;
    while (bi < bEnd && isSpace(b[bi] ?? 0)) bi++;
    if (b[bi] === COMMA) bi++;
    if (bi - checked >= INSPECT_CHECK_BYTES) {
      checked = bi;
      if (slice.due()) yield;
    }
  }
  return true;
}

/** Synchronous `a @> b` for small values (`< INSPECT_CHECK_BYTES`), avoiding per-row generators. */
function containsRangeSync(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
): boolean {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  if (bStart < bEnd && isSpace(b[bStart] ?? 0)) bStart = skipSpaceSync(b, bStart, bEnd);
  if (a[aStart] !== OPEN_ARRAY || isContainer(b[bStart] ?? 0)) {
    return containsValueRangeSync(a, aStart, aEnd, b, bStart, bEnd, 0);
  }
  let ai = aStart + 1;
  while (ai < aEnd) {
    const c = a[ai] ?? CLOSE_ARRAY;
    if (isSpace(c)) {
      ai++;
      continue;
    }
    if (c === CLOSE_ARRAY) return false;
    const avStart = ai;
    const avEnd = skipValueSync(a, ai, aEnd);
    if (avEnd < 0) throw new TypeError("Malformed stored JSON");
    if (!isContainer(c) && sameScalarRange(a, avStart, avEnd, b, bStart, bEnd)) return true;
    ai = avEnd;
    while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
    if (a[ai] === COMMA) ai++;
  }
  return false;
}

/** `a @> b`: `containsValueRangeJob`, and a top-level array also contains a scalar equal to an element. */
function* containsRangeJob(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
  slice: Slice | null,
): SlicedJob<boolean> {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  if (bStart < bEnd && isSpace(b[bStart] ?? 0)) bStart = skipSpaceSync(b, bStart, bEnd);
  if (a[aStart] !== OPEN_ARRAY || isContainer(b[bStart] ?? 0)) {
    return yield* containsValueRangeJob(a, aStart, aEnd, b, bStart, bEnd, 0, slice);
  }
  let ai = aStart + 1;
  let checked = ai;
  while (ai < aEnd) {
    const c = a[ai] ?? CLOSE_ARRAY;
    if (isSpace(c)) {
      ai++;
      continue;
    }
    if (c === CLOSE_ARRAY) return false;
    const avStart = ai;
    const avEnd = skipValueSync(a, ai, aEnd);
    if (avEnd < 0) throw new TypeError("Malformed stored JSON");
    if (!isContainer(c) && sameScalarRange(a, avStart, avEnd, b, bStart, bEnd)) return true;
    ai = avEnd;
    while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
    if (a[ai] === COMMA) ai++;
    if (slice !== null && ai - checked >= INSPECT_CHECK_BYTES) {
      checked = ai;
      if (slice.due()) yield;
    }
  }
  return false;
}

/** `value ? key`: a member's name, a string element, or the string itself. */
function exists(value: JsonValueSpan, key: Uint8Array, walk: JsonWalk): boolean {
  const kind = kindAt(value);
  if (!isContainer(kind)) {
    walk.bytes = value.bytes;
    walk.start = value.start;
    walk.end = value.end;
    return walk.stringIs(key);
  }
  walk.open(value);
  while (walk.next()) if (kind === OPEN_OBJECT ? walk.keyIs(key) : walk.stringIs(key)) return true;
  return false;
}

/** One boolean or integer per row, NULL where an argument is. */
class JsonInspect implements Compiled, SlicedEvalNode {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  readonly #walk = new JsonWalk();
  readonly #lists = new TextLists();
  readonly #host: JsonHost | null;
  constructor(
    readonly type: PhysicalType,
    readonly fn: string,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
    const host = fn === "jsonb_contains" ? (jsonHostOf(arena) ?? null) : null;
    this.#host = host;
    if (host !== null) host.memory(this);
  }
  reset(): void {
    // No variable-size buffers owned by this fixed-width kernel.
  }
  discard(job: SlicedJob<Vector>): void {
    job.return(this.#out);
  }
  #compute(first: Vector, second: Vector | undefined, row: number): number {
    const walk = this.#walk;
    const value = spanOf(first, row);
    if (second === undefined) return arrayLength(value, walk);
    if (this.fn === "jsonb_exists") {
      const key = spanOf(second, row);
      return +exists(value, key.bytes.subarray(key.start, key.end), walk);
    }
    const all = this.fn === "jsonb_exists_all";
    for (const key of this.#lists.read(second, row).items)
      if (key !== null && exists(value, key, walk) !== all) return +!all;
    return +all;
  }
  *run(batch: Batch, selection: Selection | null): SlicedJob<Vector> {
    const [first, second] = this.args.map((arg) => arg.evaluate(batch, selection));
    const data = this.#out.data;
    if (first === undefined || second === undefined || data.layout !== "bool")
      throw new TypeError(`${this.fn}: unexpected layout`);
    const { values } = data;
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    const validity = this.#validity;
    validity.fill(0);
    const firstData = flatOf(first).data;
    const secondData = flatOf(second).data;
    if (firstData.layout !== "varlen" || secondData.layout !== "varlen")
      throw new TypeError("Expected variable-width JSONB values");
    const aBytes = firstData.bytes;
    const aOffsets = firstData.offsets;
    const bBytes = secondData.bytes;
    const bOffsets = secondData.offsets;
    const slice = this.#host?.slice ?? null;
    let workBytes = 0;
    if (second.form === "constant") {
      if (isValidSlot(second, 0)) {
        const bStart = bOffsets[0] ?? 0;
        const bEnd = bOffsets[1] ?? 0;
        const pattern = compilePattern(bBytes, bStart, bEnd, 0);
        if (pattern !== null) {
          const flatNonNull = first.form === "flat" && first.validity === null;
          if (
            flatNonNull &&
            pattern.kind === "object" &&
            !pattern.hasArray &&
            pattern.bytesLen < INSPECT_CHECK_BYTES &&
            selection === null
          ) {
            for (let row = 0; row < count; row++) {
              const aStart = aOffsets[row] ?? 0;
              const aEnd = aOffsets[row + 1] ?? 0;
              values[row] =
                aEnd - aStart < INSPECT_CHECK_BYTES
                  ? +containsCompiledValue(aBytes, aStart, aEnd, pattern, 0)
                  : +(yield* containsCompiledJob(aBytes, aStart, aEnd, pattern, 0, slice));
              workBytes += aEnd - aStart;
              if (
                slice !== null &&
                ((row & (INSPECT_CHECK_ROWS - 1)) === INSPECT_CHECK_ROWS - 1 ||
                  workBytes >= INSPECT_CHECK_BYTES)
              ) {
                workBytes = 0;
                if (slice.due()) yield;
              }
            }
            const words = (count + 31) >>> 5;
            for (let w = 0; w < words - 1; w++) validity[w] = 0xffff_ffff;
            if (words > 0) {
              const rem = count & 31;
              validity[words - 1] = rem === 0 ? 0xffff_ffff : (1 << rem) - 1;
            }
          } else {
            const smallPattern = pattern.bytesLen < INSPECT_CHECK_BYTES;
            for (let k = 0; k < count; k++) {
              const row = rows[k] ?? 0;
              if (!flatNonNull && !isValidSlot(first, row)) continue;
              const aSlot = flatNonNull ? row : slotIndex(first, row);
              const aStart = aOffsets[aSlot] ?? 0;
              const aEnd = aOffsets[aSlot + 1] ?? 0;
              const aLen = aEnd - aStart;
              values[row] =
                smallPattern &&
                aLen < INSPECT_CHECK_BYTES &&
                (!pattern.hasArray || aLen * pattern.bytesLen < 65_536)
                  ? +containsCompiledValue(aBytes, aStart, aEnd, pattern, 0)
                  : +(yield* containsCompiledJob(aBytes, aStart, aEnd, pattern, 0, slice));
              validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
              workBytes += aLen;
              if (
                slice !== null &&
                ((k & (INSPECT_CHECK_ROWS - 1)) === INSPECT_CHECK_ROWS - 1 ||
                  workBytes >= INSPECT_CHECK_BYTES)
              ) {
                workBytes = 0;
                if (slice.due()) yield;
              }
            }
          }
        } else {
          const bLen = bEnd - bStart;
          const smallB = bLen < INSPECT_CHECK_BYTES;
          for (let k = 0; k < count; k++) {
            const row = rows[k] ?? 0;
            if (!isValidSlot(first, row)) continue;
            const aSlot = slotIndex(first, row);
            const aStart = aOffsets[aSlot] ?? 0;
            const aEnd = aOffsets[aSlot + 1] ?? 0;
            const aLen = aEnd - aStart;
            values[row] =
              smallB && aLen < INSPECT_CHECK_BYTES && aLen * bLen < 65_536
                ? +containsRangeSync(aBytes, aStart, aEnd, bBytes, bStart, bEnd)
                : +(yield* containsRangeJob(aBytes, aStart, aEnd, bBytes, bStart, bEnd, slice));
            validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
            workBytes += aLen + bLen;
            if (
              slice !== null &&
              ((k & (INSPECT_CHECK_ROWS - 1)) === INSPECT_CHECK_ROWS - 1 ||
                workBytes >= INSPECT_CHECK_BYTES)
            ) {
              workBytes = 0;
              if (slice.due()) yield;
            }
          }
        }
      }
    } else if (
      first.form === "flat" &&
      first.validity === null &&
      second.form === "flat" &&
      second.validity === null
    ) {
      if (selection === null) {
        for (let row = 0; row < count; row++) {
          const aStart = aOffsets[row] ?? 0;
          const aEnd = aOffsets[row + 1] ?? 0;
          const bStart = bOffsets[row] ?? 0;
          const bEnd = bOffsets[row + 1] ?? 0;
          const aLen = aEnd - aStart;
          const bLen = bEnd - bStart;
          values[row] =
            aLen < INSPECT_CHECK_BYTES && bLen < INSPECT_CHECK_BYTES && aLen * bLen < 65_536
              ? +containsRangeSync(aBytes, aStart, aEnd, bBytes, bStart, bEnd)
              : +(yield* containsRangeJob(aBytes, aStart, aEnd, bBytes, bStart, bEnd, slice));
          workBytes += aLen + bLen;
          if (
            slice !== null &&
            ((row & (INSPECT_CHECK_ROWS - 1)) === INSPECT_CHECK_ROWS - 1 ||
              workBytes >= INSPECT_CHECK_BYTES)
          ) {
            workBytes = 0;
            if (slice.due()) yield;
          }
        }
        const words = (count + 31) >>> 5;
        for (let w = 0; w < words - 1; w++) validity[w] = 0xffff_ffff;
        if (words > 0) {
          const rem = count & 31;
          validity[words - 1] = rem === 0 ? 0xffff_ffff : (1 << rem) - 1;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const row = rows[k] ?? 0;
          const aStart = aOffsets[row] ?? 0;
          const aEnd = aOffsets[row + 1] ?? 0;
          const bStart = bOffsets[row] ?? 0;
          const bEnd = bOffsets[row + 1] ?? 0;
          const aLen = aEnd - aStart;
          const bLen = bEnd - bStart;
          values[row] =
            aLen < INSPECT_CHECK_BYTES && bLen < INSPECT_CHECK_BYTES && aLen * bLen < 65_536
              ? +containsRangeSync(aBytes, aStart, aEnd, bBytes, bStart, bEnd)
              : +(yield* containsRangeJob(aBytes, aStart, aEnd, bBytes, bStart, bEnd, slice));
          validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
          workBytes += aLen + bLen;
          if (
            slice !== null &&
            ((k & (INSPECT_CHECK_ROWS - 1)) === INSPECT_CHECK_ROWS - 1 ||
              workBytes >= INSPECT_CHECK_BYTES)
          ) {
            workBytes = 0;
            if (slice.due()) yield;
          }
        }
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] ?? 0;
        if (!isValidSlot(first, row) || !isValidSlot(second, row)) continue;
        const aSlot = slotIndex(first, row);
        const bSlot = slotIndex(second, row);
        const aStart = aOffsets[aSlot] ?? 0;
        const aEnd = aOffsets[aSlot + 1] ?? 0;
        const bStart = bOffsets[bSlot] ?? 0;
        const bEnd = bOffsets[bSlot + 1] ?? 0;
        const aLen = aEnd - aStart;
        const bLen = bEnd - bStart;
        values[row] =
          aLen < INSPECT_CHECK_BYTES && bLen < INSPECT_CHECK_BYTES && aLen * bLen < 65_536
            ? +containsRangeSync(aBytes, aStart, aEnd, bBytes, bStart, bEnd)
            : +(yield* containsRangeJob(aBytes, aStart, aEnd, bBytes, bStart, bEnd, slice));
        validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
        workBytes += aLen + bLen;
        if (
          slice !== null &&
          ((k & (INSPECT_CHECK_ROWS - 1)) === INSPECT_CHECK_ROWS - 1 ||
            workBytes >= INSPECT_CHECK_BYTES)
        ) {
          workBytes = 0;
          if (slice.due()) yield;
        }
      }
    }
    this.#out.length = batch.length;
    this.#out.validity = validity;
    return this.#out;
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    if (this.fn === "jsonb_contains") {
      if (this.#host !== null) return this.#host.evaluate(this, batch, selection);
      const job = this.run(batch, selection);
      for (;;) {
        const step = job.next();
        if (step.done) return step.value;
      }
    }
    const [first, second] = this.args.map((arg) => arg.evaluate(batch, selection));
    const data = this.#out.data;
    if (first === undefined || (data.layout !== "bool" && data.layout !== "i32"))
      throw new TypeError(`${this.fn}: unexpected layout`);
    const { values } = data;
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    const validity = this.#validity;
    validity.fill(0);
    this.#lists.begin();
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (!isValidSlot(first, row) || (second !== undefined && !isValidSlot(second, row))) continue;
      values[row] = this.#compute(first, second, row);
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = validity;
    return this.#out;
  }
}

export function compileJsonInspect(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  const [value] = args;
  if (value === undefined) throw new TypeError(`${fn} needs an argument`);
  if (fn !== "json_typeof" && fn !== "jsonb_typeof") return new JsonInspect(type, fn, args, arena);
  const out = new VarlenTextOut(type, arena);
  return {
    type,
    evaluate(batch, selection) {
      const input = value.evaluate(batch, selection);
      return out.build(batch.length, selection, fn, (row) =>
        isValidSlot(input, row) ? typeName(kindAt(spanOf(input, row))) : null,
      );
    },
  };
}
