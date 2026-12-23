/**
 * JSON and JSONB functions with a fixed-width or short result, as batch kernels: json_typeof,
 * json_array_length, `@>` (jsonb_contains) and `?`, `?|`, `?&` (jsonb_exists…).
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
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
  const kind = a[aStart] ?? 0;
  if (kind !== b[bStart]) return false;
  if (kind === 45 || (kind >= 48 && kind <= 57)) {
    aEnd = significantEnd(a, aStart, aEnd);
    if (!bTrimmed) bEnd = significantEnd(b, bStart, bEnd);
  }
  const length = aEnd - aStart;
  if (length !== bEnd - bStart) return false;
  for (let k = 0; k < length; k++) if (a[aStart + k] !== b[bStart + k]) return false;
  return true;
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
  b: Uint8Array,
  bStart: number,
  bEnd: number,
  bHasEscape: boolean,
): number {
  if (!bHasEscape && indexWithin(a, BACKSLASH, aStart + 1, aEnd - 1) < 0) {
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

type CompiledPattern =
  | {
      readonly kind: "scalar";
      readonly first: number;
      readonly bytes: Uint8Array;
      readonly start: number;
      readonly end: number;
    }
  | { readonly kind: "object"; readonly entries: readonly CompiledEntry[] }
  | { readonly kind: "array"; readonly items: readonly CompiledPattern[] };

interface CompiledEntry {
  readonly bytes: Uint8Array;
  readonly keyStart: number;
  readonly keyEnd: number;
  readonly hasEscape: boolean;
  readonly value: CompiledPattern;
}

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
    const trimmed =
      first === 45 || (first >= 48 && first <= 57) ? significantEnd(bytes, start, end) : end;
    return { kind: "scalar", first, bytes, start, end: trimmed };
  }
  if (depth >= MAX_COMPILE_DEPTH) return null;
  let at = start + 1;
  if (first === OPEN_OBJECT) {
    const entries: CompiledEntry[] = [];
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
    return { kind: "object", entries };
  }
  const items: CompiledPattern[] = [];
  while (at < end) {
    at = skipSpaceSync(bytes, at, end);
    if (at >= end || bytes[at] === CLOSE_ARRAY) break;
    const vStart = at;
    const vEnd = skipValueSync(bytes, at, end);
    if (vEnd < 0) throw new TypeError("Malformed stored JSON");
    const item = compilePattern(bytes, vStart, vEnd, depth + 1);
    if (item === null) return null;
    items.push(item);
    at = skipSpaceSync(bytes, vEnd, end);
    if (bytes[at] === COMMA) at++;
  }
  return { kind: "array", items };
}

/** Zero-allocation containment check against a precompiled constant RHS. */
function containsCompiledValue(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  pattern: CompiledPattern,
  depth: number,
): boolean {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  const aFirst = a[aStart] ?? 0;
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
  for (const wanted of pattern.items) {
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

/** `a @> pattern` at top level: an array also contains a scalar equal to any of its elements. */
function containsCompiled(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  pattern: CompiledPattern,
): boolean {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  if (a[aStart] !== OPEN_ARRAY || pattern.kind !== "scalar")
    return containsCompiledValue(a, aStart, aEnd, pattern, 0);
  let at = aStart + 1;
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
    if (sameScalarRange(a, vStart, vEnd, pattern.bytes, pattern.start, pattern.end, true))
      return true;
    at = vEnd;
    while (at < aEnd && isSpace(a[at] ?? 0)) at++;
    if (a[at] === COMMA) at++;
  }
  return false;
}

/** Zero-allocation containment check for non-constant or deeply nested RHS values. */
function containsValueRange(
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
  const kind = b[bStart] ?? 0;
  if (!isContainer(kind))
    return !isContainer(a[aStart] ?? 0) && sameScalarRange(a, aStart, aEnd, b, bStart, bEnd);
  if (a[aStart] !== kind) return false;
  if (depth > MAX_COMPARE_DEPTH) throw jsonError("stack depth limit exceeded", "54001");
  let bi = bStart + 1;
  if (kind === OPEN_OBJECT) {
    let ai = aStart + 1;
    while (bi < bEnd) {
      bi = skipSpaceSync(b, bi, bEnd);
      if (bi >= bEnd || b[bi] === CLOSE_OBJECT) return true;
      const bkStart = bi;
      const bkEnd = skipStringSync(b, bi, bEnd);
      if (bkEnd < 0) throw new TypeError("Malformed stored JSON");
      bi = skipSpaceSync(b, bkEnd, bEnd);
      if (b[bi] !== COLON) throw new TypeError("Malformed stored JSON");
      bi = skipSpaceSync(b, bi + 1, bEnd);
      const bvStart = bi;
      const bvEnd = skipValueSync(b, bi, bEnd);
      if (bvEnd < 0) throw new TypeError("Malformed stored JSON");
      const bHasEscape = indexWithin(b, BACKSLASH, bkStart + 1, bkEnd - 1) >= 0;
      let matched = false;
      while (ai < aEnd) {
        const c = a[ai] ?? CLOSE_OBJECT;
        if (isSpace(c)) {
          ai++;
          continue;
        }
        if (c === CLOSE_OBJECT) return false;
        const akStart = ai;
        const akEnd = skipStringSync(a, ai, aEnd);
        if (akEnd < 0) throw new TypeError("Malformed stored JSON");
        const cmp = compareCanonicalKey(a, akStart, akEnd, b, bkStart, bkEnd, bHasEscape);
        if (cmp > 0) return false;
        ai = akEnd;
        while (ai < aEnd && a[ai] !== COLON) ai++;
        ai++;
        while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
        const avStart = ai;
        const avEnd = skipValueSync(a, ai, aEnd);
        if (avEnd < 0) throw new TypeError("Malformed stored JSON");
        ai = avEnd;
        while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
        if (a[ai] === COMMA) ai++;
        if (cmp === 0) {
          if (!containsValueRange(a, avStart, avEnd, b, bvStart, bvEnd, depth + 1)) return false;
          matched = true;
          break;
        }
      }
      if (!matched) return false;
      bi = skipSpaceSync(b, bvEnd, bEnd);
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
      if (containsValueRange(a, avStart, avEnd, b, bvStart, bvEnd, depth + 1)) {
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

/** `a @> b`: `containsValueRange`, and a top-level array also contains a scalar equal to an element. */
function containsRange(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
): boolean {
  if (aStart < aEnd && isSpace(a[aStart] ?? 0)) aStart = skipSpaceSync(a, aStart, aEnd);
  if (bStart < bEnd && isSpace(b[bStart] ?? 0)) bStart = skipSpaceSync(b, bStart, bEnd);
  if (a[aStart] !== OPEN_ARRAY || isContainer(b[bStart] ?? 0))
    return containsValueRange(a, aStart, aEnd, b, bStart, bEnd, 0);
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
    if (sameScalarRange(a, avStart, avEnd, b, bStart, bEnd)) return true;
    ai = avEnd;
    while (ai < aEnd && isSpace(a[ai] ?? 0)) ai++;
    if (a[ai] === COMMA) ai++;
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
class JsonInspect implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  readonly #walk = new JsonWalk();
  readonly #lists = new TextLists();
  constructor(
    readonly type: PhysicalType,
    readonly fn: string,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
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
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const [first, second] = this.args.map((arg) => arg.evaluate(batch, selection));
    const data = this.#out.data;
    if (first === undefined || (data.layout !== "bool" && data.layout !== "i32"))
      throw new TypeError(`${this.fn}: unexpected layout`);
    const { values } = data;
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    const validity = this.#validity;
    validity.fill(0);
    if (this.fn === "jsonb_contains" && second !== undefined) {
      const firstData = flatOf(first).data;
      const secondData = flatOf(second).data;
      if (firstData.layout !== "varlen" || secondData.layout !== "varlen")
        throw new TypeError("Expected variable-width JSONB values");
      const aBytes = firstData.bytes;
      const aOffsets = firstData.offsets;
      const bBytes = secondData.bytes;
      const bOffsets = secondData.offsets;
      if (second.form === "constant") {
        if (isValidSlot(second, 0)) {
          const pattern = compilePattern(bBytes, bOffsets[0] ?? 0, bOffsets[1] ?? 0, 0);
          if (pattern !== null) {
            const flatNonNull = first.form === "flat" && first.validity === null;
            if (flatNonNull && pattern.kind === "object" && selection === null) {
              for (let row = 0; row < count; row++) {
                values[row] = +containsCompiledValue(
                  aBytes,
                  aOffsets[row] ?? 0,
                  aOffsets[row + 1] ?? 0,
                  pattern,
                  0,
                );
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
                if (!flatNonNull && !isValidSlot(first, row)) continue;
                const aSlot = flatNonNull ? row : slotIndex(first, row);
                values[row] = +containsCompiled(
                  aBytes,
                  aOffsets[aSlot] ?? 0,
                  aOffsets[aSlot + 1] ?? 0,
                  pattern,
                );
                validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
              }
            }
          } else {
            const bStart = bOffsets[0] ?? 0;
            const bEnd = bOffsets[1] ?? 0;
            for (let k = 0; k < count; k++) {
              const row = rows[k] ?? 0;
              if (!isValidSlot(first, row)) continue;
              const aSlot = slotIndex(first, row);
              values[row] = +containsRange(
                aBytes,
                aOffsets[aSlot] ?? 0,
                aOffsets[aSlot + 1] ?? 0,
                bBytes,
                bStart,
                bEnd,
              );
              validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
            }
          }
        }
      } else {
        for (let k = 0; k < count; k++) {
          const row = rows[k] ?? 0;
          if (!isValidSlot(first, row) || !isValidSlot(second, row)) continue;
          const aSlot = slotIndex(first, row);
          const bSlot = slotIndex(second, row);
          values[row] = +containsRange(
            aBytes,
            aOffsets[aSlot] ?? 0,
            aOffsets[aSlot + 1] ?? 0,
            bBytes,
            bOffsets[bSlot] ?? 0,
            bOffsets[bSlot + 1] ?? 0,
          );
          validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
        }
      }
      this.#out.length = batch.length;
      this.#out.validity = validity;
      return this.#out;
    }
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
