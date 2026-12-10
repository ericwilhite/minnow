/** LIKE over UTF-8 code points, no regex, recursion or decoded row; linear in text and pattern.
 * PostgreSQL like_match.c owns wildcard/escape traversal, including reachable 22025 errors.
 */
import { likeLower } from "./like-case.js";
import type { ScalarExpr, Collation } from "../../ir/ir.js";
import type { Batch, Selection, Vector } from "../../vector/vector.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import {
  ExpressionMemoryError,
  SLICE_DUE,
  rowsDue,
  countIn,
  rowsIn,
  flatOf,
  slotIndex,
  isValidSlot,
  setValidity,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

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
/** `token`'s character for `_`, for `%`, and for an escape that ends the pattern. */
const ANY = -1,
  PERCENT = -2,
  DANGLING = -3;
/** Where the token `token` last read ends (one synchronous call, no retained state). */
let tokenEnd = 0;
/** The pattern token at `j` (`j < stop`): its character, `ANY`, `PERCENT` or `DANGLING`. */
function token(p: Uint8Array, j: number, stop: number, escape: number): number {
  const b = p[j] ?? 0;
  if (b < 128 && b !== 37 && b !== 95 && b !== escape) {
    tokenEnd = j + 1;
    return b;
  }
  const c = point(p, j),
    next = j + width(p[j] ?? 0);
  if (c === escape) {
    if (next === stop) {
      tokenEnd = stop;
      return DANGLING;
    }
    tokenEnd = next + width(p[next] ?? 0);
    return point(p, next);
  }
  tokenEnd = next;
  return c === 37 ? PERCENT : c === 95 ? ANY : c;
}
function fold(c: number, insensitive: boolean, unicode: boolean): number {
  return insensitive ? likeLower(c, unicode) : c;
}
/** Text exhausted: PostgreSQL's LIKE_ABORT, no later start can match either. */
const EXHAUSTED = -2;
/**
 * Tokens [j, e) of one segment (literals and `_`) against the text at `i`: the end of the match,
 * −1 on a mismatch, or `EXHAUSTED` when the text ends first.
 */
function matchAt(
  t: Uint8Array,
  i: number,
  end: number,
  p: Uint8Array,
  j: number,
  e: number,
  escape: number,
  insensitive: boolean,
  unicode: boolean,
): number {
  while (j < e) {
    if (i === end) return EXHAUSTED;
    const b = p[j] ?? 0;
    if (!insensitive && b < 128 && b !== 37 && b !== 95 && b !== escape) {
      if (t[i] !== b) return -1;
      i += 1;
      j += 1;
      continue;
    }
    const c = token(p, j, e, escape);
    j = tokenEnd;
    if (c !== ANY && fold(c, insensitive, unicode) !== fold(point(t, i), insensitive, unicode))
      return -1;
    i += width(t[i] ?? 0);
  }
  return i;
}

/**
 * Pattern-sized search tables (a segment's folded characters and its KMP failure function),
 * charged to the kernel's arena as they grow. Refused growth falls back to the direct search.
 */
export class LikeScratch {
  codes = new Int32Array(0);
  fail = new Int32Array(0);
  constructor(readonly arena: OutputArena | null) {}
  reserve(n: number): boolean {
    if (n <= this.codes.length) return true;
    const capacity = Math.max(n, 2 * this.codes.length);
    if (this.arena !== null) {
      try {
        this.arena.take(8 * capacity);
      } catch (error) {
        if (error instanceof ExpressionMemoryError) return false;
        throw error;
      }
      this.arena.give(8 * this.codes.length);
    }
    this.codes = new Int32Array(capacity);
    this.fail = new Int32Array(capacity);
    return true;
  }
}

/**
 * The leftmost occurrence of segment [j, e) (`n` characters) in the text at or after `i`: the end
 * of that match, or −1. A segment without `_` is found by KMP over folded characters, in time
 * linear in text and segment. One with an inner `_` tries each start directly.
 */
function find(
  t: Uint8Array,
  i: number,
  end: number,
  p: Uint8Array,
  j: number,
  e: number,
  n: number,
  any: boolean,
  escape: number,
  insensitive: boolean,
  unicode: boolean,
  scratch: LikeScratch,
): number {
  if (any || !scratch.reserve(n)) {
    for (let s = i; s < end; s += width(t[s] ?? 0)) {
      const matched = matchAt(t, s, end, p, j, e, escape, insensitive, unicode);
      if (matched >= 0) return matched;
      if (matched === EXHAUSTED) return -1;
    }
    return -1;
  }
  const codes = scratch.codes,
    fail = scratch.fail;
  for (let k = 0, at = j; at < e; k++) {
    codes[k] = fold(token(p, at, e, escape), insensitive, unicode);
    at = tokenEnd;
  }
  fail[0] = 0;
  for (let k = 1, q = 0; k < n; k++) {
    const c = codes[k] ?? 0;
    while (q > 0 && c !== codes[q]) q = fail[q - 1] ?? 0;
    if (c === codes[q]) q++;
    fail[k] = q;
  }
  for (let s = i, q = 0; s < end;) {
    const c = fold(point(t, s), insensitive, unicode);
    s += width(t[s] ?? 0);
    while (q > 0 && c !== codes[q]) q = fail[q - 1] ?? 0;
    if (c === codes[q] && ++q === n) return s;
  }
  return -1;
}
/** After the text ends: only `%` may remain. */
function onlyPercents(p: Uint8Array, j: number, stop: number, escape: number): boolean {
  while (j < stop && point(p, j) === 37 && escape !== 37) j += 1;
  return j === stop;
}

/**
 * PostgreSQL's MatchText, without its backtracking. The pattern is segments between `%`: the
 * first is anchored at the text's start, each middle one matches at its leftmost occurrence (a
 * later `%` absorbs whatever an earlier choice would have left), and the last is anchored at the
 * text's end. Each `%` takes the `_` and `%` after it first, as like_match.c does.
 *
 * Errors follow PostgreSQL's traversal exactly: an escape that ends the pattern raises 22025 only
 * where like_match.c reaches it with text left (in the anchored head), right after a `%` run, or
 * when the last segment before it occurs with at least one character after it (the first start
 * PostgreSQL would try that gets that far).
 *
 * Cost: linear in text and pattern, except a middle or dangling segment with an inner `_`
 * (text × segment, searched start by start).
 */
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
  scratch: LikeScratch = new LikeScratch(null),
): boolean {
  let i = from,
    j = start;
  for (;;) {
    if (j === stop) return i === end;
    if (i === end) return onlyPercents(p, j, stop, escape);
    const b = p[j] ?? 0;
    if (!insensitive && b < 128 && b !== 37 && b !== 95 && b !== escape) {
      // A plain ASCII byte: the text's byte must be the same (a lead byte never is).
      if (t[i] !== b) return false;
      i += 1;
      j += 1;
      continue;
    }
    const c = token(p, j, stop, escape);
    if (c === PERCENT) break;
    if (c === DANGLING) invalidEscape();
    if (c !== ANY && fold(c, insensitive, unicode) !== fold(point(t, i), insensitive, unicode))
      return false;
    i += width(t[i] ?? 0);
    j = tokenEnd;
  }
  // At a `%` with text left.
  for (;;) {
    let c: number;
    for (;;) {
      j += 1;
      if (j === stop) return true;
      c = point(p, j);
      if (c === 95 && c !== escape) {
        if (i === end) return false;
        i += width(t[i] ?? 0);
      } else if (c !== 37 || c === escape) break;
    }
    if (c === escape && j + width(p[j] ?? 0) === stop) invalidEscape();
    let e = j,
      n = 0,
      any = false,
      dangling = false;
    while (e < stop) {
      const c = token(p, e, stop, escape);
      if (c === PERCENT) break;
      if (c === DANGLING) {
        dangling = true;
        break;
      }
      if (c === ANY) any = true;
      n++;
      e = tokenEnd;
    }
    if (e === stop) {
      // The last segment: it must end the text.
      let count = 0;
      for (let s = i; s < end; s += width(t[s] ?? 0)) count++;
      if (count < n) return false;
      for (let k = count - n; k > 0; k--) i += width(t[i] ?? 0);
      return matchAt(t, i, end, p, j, e, escape, insensitive, unicode) === end;
    }
    const found = find(t, i, end, p, j, e, n, any, escape, insensitive, unicode, scratch);
    if (dangling) {
      if (found >= 0 && found < end) invalidEscape();
      return false;
    }
    if (found < 0) return false;
    i = found;
    j = e;
    if (i === end) return onlyPercents(p, j, stop, escape);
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
  if (mode === "similar") throw new UnsupportedPlanError("SIMILAR TO");
  if (collation != null && !["C", "POSIX", "default"].includes(collation))
    throw new UnsupportedPlanError(`LIKE under collation ${collation}`);
  if (arg.type.kind !== "text" || pattern.type.kind !== "text")
    throw new UnsupportedPlanError("LIKE over non-text input");
  const esc = escape ?? "\\";
  // Invalid ESCAPE is an execution error, after strict NULL propagation, never prepare-time.
  const e = esc.length === 0 ? -1 : (esc.codePointAt(0) ?? -1);
  const validEscape = esc.length === 0 || esc.length === (e > 65535 ? 2 : 1);
  const out = arena.flat({ kind: "bool" });
  const scratch = new LikeScratch(arena);
  const unicode = collation !== "C" && collation !== "POSIX";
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
      let nulls = false,
        previous = 0;
      for (let k = 0; k < countIn(rows, batch.length); k++) {
        // A row can cost far more than a slice: a host gets the batch back between rows, checked
        // after every long row and every 32 short ones (the clock costs about a short row).
        if (k > 0 && (previous >= 64 || (k & 31) === 0) && rowsDue()) throw SLICE_DUE;
        previous = 0;
        const row = rowsIn(rows)[k] ?? 0;
        if (!isValidSlot(b, row)) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        if (!validEscape)
          throw new ExecutionError("invalid escape string", "MINNOW_INVALID_ESCAPE", "22025");
        if (!isValidSlot(a, row)) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        const ai = slotIndex(a, row),
          bi = slotIndex(b, row),
          from = av.data.offsets[ai] ?? 0,
          end = av.data.offsets[ai + 1] ?? 0,
          start = bv.data.offsets[bi] ?? 0,
          stop = bv.data.offsets[bi + 1] ?? 0;
        previous = end - from + stop - start;
        const matched = matchLike(
          av.data.bytes,
          from,
          end,
          bv.data.bytes,
          start,
          stop,
          e,
          mode === "ilike",
          unicode,
          scratch,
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
