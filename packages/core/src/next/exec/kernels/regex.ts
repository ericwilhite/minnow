/**
 * Self-contained POSIX regular expression and SIMILAR TO scalar kernels for 1.0 execution.
 *
 * Implements PostgreSQL ARE semantics: leftmost-longest POSIX alternation, UTF-8 POSIX character
 * classes, capture groups, lockstep Thompson NFA / PikeVM execution (linear in input length with
 * zero exponential backtracking), and governor-charged `VarlenTextOut` outputs with PostgreSQL
 * SQLSTATEs (`2201B`, `22023`, `54000`, `0A000`).
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector, VectorData } from "../../vector/vector.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import { MAX_TEXT_OUTPUT_BYTES, VarlenTextOut } from "./text.js";
import {
  countIn,
  isValidSlot,
  rowsIn,
  setValidity,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const MAX_NESTING_DEPTH = 64;
const MAX_PATTERN_CHARS = 16_384;
const MAX_STATES = 65_536;
const MAX_REPEAT = 255;
const MAX_WORK_STEPS = 200_000_000;
const UTF8_DECODER = new TextDecoder();

const ALPHA_NON_ASCII = /^\p{L}$/u;
const LOWER_NON_ASCII = /^[\p{Ll}\p{Lt}]$/u;
const UPPER_NON_ASCII = /^[\p{Lu}\p{Lt}]$/u;
const TITLECASE_NON_ASCII = /^\p{Lt}$/u;
const PUNCT_NON_ASCII = /^[\p{P}\p{S}]$/u;
const NON_CTRL_NON_ASCII = /^\P{C}$/u;

type VarlenData = Extract<VectorData, { layout: "varlen" }>;

function readText(vector: Vector, row: number): string {
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data as VarlenData;
  const bytes = data.bytes.subarray(data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
  return bytes.length === 0 ? "" : UTF8_DECODER.decode(bytes);
}

function isDigit(cp: number): boolean {
  return cp >= 48 && cp <= 57;
}

function isSpace(cp: number): boolean {
  if (cp === 32 || (cp >= 9 && cp <= 13)) return true;
  if (cp < 0x80) return false;
  // PostgreSQL UTF-8 locale whitespace: includes NEL (0x85), OGHAM (0x1680), U+2000..U+200A,
  // line/paragraph separators (0x2028/0x2029), MMSP (0x205F), ideographic space (0x3000),
  // and excludes non-breaking spaces (0x00A0, 0x202F).
  return (
    cp === 0x0085 ||
    cp === 0x1680 ||
    (cp >= 0x2000 && cp <= 0x200a) ||
    cp === 0x2028 ||
    cp === 0x2029 ||
    cp === 0x205f ||
    cp === 0x3000
  );
}

function isBlank(cp: number): boolean {
  return cp === 32 || cp === 9;
}

function isCntrl(cp: number): boolean {
  return (cp >= 0 && cp <= 0x1f) || cp === 0x7f;
}

function isXdigit(cp: number): boolean {
  return (cp >= 48 && cp <= 57) || (cp >= 65 && cp <= 70) || (cp >= 97 && cp <= 102);
}

function isAlpha(cp: number): boolean {
  if ((cp >= 65 && cp <= 90) || (cp >= 97 && cp <= 122)) return true;
  if (cp < 0x80) return false;
  return ALPHA_NON_ASCII.test(String.fromCodePoint(cp));
}

function isLower(cp: number): boolean {
  if (cp >= 97 && cp <= 122) return true;
  if (cp < 0x80) return false;
  return LOWER_NON_ASCII.test(String.fromCodePoint(cp));
}

function isUpper(cp: number): boolean {
  if (cp >= 65 && cp <= 90) return true;
  if (cp < 0x80) return false;
  return UPPER_NON_ASCII.test(String.fromCodePoint(cp));
}

function isAlnum(cp: number): boolean {
  return isDigit(cp) || isAlpha(cp);
}

function isWord(cp: number): boolean {
  return cp === 95 || isAlnum(cp);
}

function isPunct(cp: number): boolean {
  if (
    cp === 0x00ad ||
    (cp >= 0x21 && cp <= 0x2f) ||
    (cp >= 0x3a && cp <= 0x40) ||
    (cp >= 0x5b && cp <= 0x60) ||
    (cp >= 0x7b && cp <= 0x7e)
  )
    return true;
  if (cp < 0x80) return false;
  return PUNCT_NON_ASCII.test(String.fromCodePoint(cp));
}

function isGraph(cp: number): boolean {
  if (cp === 0x00ad || (cp >= 0x21 && cp <= 0x7e)) return true;
  if (cp < 0x80) return false;
  return !isSpace(cp) && NON_CTRL_NON_ASCII.test(String.fromCodePoint(cp));
}

function isPrint(cp: number): boolean {
  return cp === 0x20 || cp === 0x00ad || isGraph(cp);
}

/** 1:1 Unicode lowercase fold matching PostgreSQL (does NOT fold U+017F 'ſ' to 's' or titlecase Lt like 'ǅ'). */
function foldLower(cp: number): number {
  if (cp >= 65 && cp <= 90) return cp + 32;
  if (cp < 0x80) return cp;
  const s = String.fromCodePoint(cp);
  if (TITLECASE_NON_ASCII.test(s)) return cp;
  const lower = s.toLowerCase();
  if (lower === s) return cp;
  const first = lower.codePointAt(0);
  if (first === undefined) return cp;
  const expectedLen = first > 0xffff ? 2 : 1;
  return lower.length === expectedLen ? first : cp;
}

/** 1:1 Unicode uppercase fold matching PostgreSQL. */
function foldUpper(cp: number): number {
  if (cp >= 97 && cp <= 122) return cp - 32;
  if (cp < 0x80) return cp;
  const s = String.fromCodePoint(cp);
  const upper = s.toUpperCase();
  if (upper === s) return cp;
  const first = upper.codePointAt(0);
  if (first === undefined) return cp;
  const expectedLen = first > 0xffff ? 2 : 1;
  return upper.length === expectedLen ? first : cp;
}

type CharPredicate = (cp: number) => boolean;

const POSIX_PREDICATES: Readonly<Record<string, CharPredicate>> = {
  alnum: isAlnum,
  alpha: isAlpha,
  blank: isBlank,
  cntrl: isCntrl,
  digit: isDigit,
  graph: isGraph,
  lower: isLower,
  print: isPrint,
  punct: isPunct,
  space: isSpace,
  upper: isUpper,
  word: isWord,
  xdigit: isXdigit,
};

type Node =
  | { readonly kind: "character"; readonly matches: CharPredicate }
  | {
      readonly kind: "assert";
      readonly accepts: (input: string, position: number) => boolean;
      readonly atZero?: true;
    }
  | { readonly kind: "sequence"; readonly children: readonly Node[] }
  | { readonly kind: "alternative"; readonly children: readonly Node[] }
  | {
      readonly kind: "group";
      readonly child: Node;
      readonly group: number;
      readonly endGroup: number;
    }
  | { readonly kind: "repeat"; readonly child: Node; readonly min: number; readonly max: number };

type Instruction =
  | { readonly kind: "character"; readonly matches: CharPredicate; readonly next: number }
  | {
      readonly kind: "assert";
      readonly accepts: (input: string, position: number) => boolean;
      readonly next: number;
    }
  | {
      readonly kind: "save";
      readonly slot: number;
      readonly clearUntil?: number;
      readonly next: number;
    }
  | { kind: "split"; first: number; readonly second: number }
  | { readonly kind: "match" };

function required<T>(value: T | undefined): T {
  if (value === undefined)
    throw new ExecutionError("Invalid regular expression program", "MINNOW_REGEX_INVALID", "2201B");
  return value;
}

const VALID_FLAGS = new Set(["g", "i", "c", "n", "m", "p", "w", "s", "q", "x", "t"]);

function invalidRegex(reason: string): never {
  throw new ExecutionError(
    `invalid regular expression: ${reason}`,
    "MINNOW_REGEX_INVALID",
    "2201B",
  );
}

function unsupportedRegex(feature: string): never {
  throw new UnsupportedPlanError(`regular expression ${feature}`, { construct: "function" });
}

function limitExceeded(reason: string): never {
  throw new ExecutionError(reason, "MINNOW_REGEX_LIMIT", "54000");
}

/**
 * POSIX/PG leftmost-longest preference for two completed matches at the same start.
 * PostgreSQL's Spencer engine breaks same-end capture ties per quantifier minimum:
 * - min === 0 with repetition (`*`, `{0,n}` with n >= 2): prefer earlier start (fewest iterations, longest first).
 * - min >= 1 or unquantified (`+`, `{m,n}` with m >= 1): prefer later start (later/more iterations).
 */
function preferredCaptures(
  candidate: readonly number[],
  current: readonly number[],
  preferEarlierStart: readonly boolean[],
): boolean {
  const candStart = candidate[0] ?? -1;
  const curStart = current[0] ?? -1;
  if (candStart !== curStart) return candStart < curStart;
  const candEnd = candidate[1] ?? -1;
  const curEnd = current[1] ?? -1;
  if (candEnd !== curEnd) return candEnd > curEnd;
  for (let i = 2; i < candidate.length; i += 2) {
    const cs = candidate[i] ?? -1;
    const ce = candidate[i + 1] ?? -1;
    const os = current[i] ?? -1;
    const oe = current[i + 1] ?? -1;
    if (cs < 0 !== os < 0) return cs >= 0;
    if (ce !== oe) {
      if (ce < 0) return false;
      if (oe < 0) return true;
      return ce > oe;
    }
    if (cs !== os) return preferEarlierStart[i >> 1] === true ? cs < os : cs > os;
  }
  return false;
}

/** POSIX/PG thread preference at the same NFA instruction and input position. */
function preferredThread(
  candidate: readonly number[],
  current: readonly number[],
  preferEarlierStart: readonly boolean[],
): boolean {
  const candStart = candidate[0] ?? -1;
  const curStart = current[0] ?? -1;
  if (candStart !== curStart) return candStart < curStart;
  for (let i = 2; i < candidate.length; i += 2) {
    const cs = candidate[i] ?? -1;
    const ce = candidate[i + 1] ?? -1;
    const os = current[i] ?? -1;
    const oe = current[i + 1] ?? -1;
    if (cs < 0 !== os < 0) return cs >= 0;
    if (ce !== oe) {
      if (ce < 0) return false;
      if (oe < 0) return true;
      return ce > oe;
    }
    if (cs !== os) return preferEarlierStart[i >> 1] === true ? cs < os : cs > os;
  }
  return false;
}

function validateFlags(flags: string, allowGlobal: boolean): void {
  for (const ch of flags) {
    if (!VALID_FLAGS.has(ch) || (!allowGlobal && ch === "g")) {
      throw new ExecutionError(
        `invalid regular expression option: "${ch}"`,
        "MINNOW_INVALID_PARAM",
        "22023",
      );
    }
  }
}

function codePointBefore(input: string, position: number): number {
  if (position <= 0) return -1;
  const low = input.charCodeAt(position - 1);
  if (low >= 0xdc00 && low <= 0xdfff && position >= 2) {
    const high = input.charCodeAt(position - 2);
    if (high >= 0xd800 && high <= 0xdbff) {
      return ((high - 0xd800) << 10) + (low - 0xdc00) + 0x10000;
    }
  }
  return low;
}

function hexDigit(ch: string): number {
  const c = ch.charCodeAt(0);
  if (c >= 48 && c <= 57) return c - 48;
  if (c >= 65 && c <= 70) return c - 55;
  if (c >= 97 && c <= 102) return c - 87;
  return -1;
}

function parseHexEscape(pattern: string, start: number): { cp: number; next: number } {
  let cursor = start;
  let value = 0;
  let count = 0;
  while (cursor < pattern.length && count < 8) {
    const d = hexDigit(pattern[cursor] ?? "");
    if (d < 0) break;
    value = (value * 16 + d) & 0x7fffffff;
    cursor += 1;
    count += 1;
  }
  if (count === 0) invalidRegex("invalid escape (\\) sequence");
  if (value > 0x10ffff) invalidRegex("invalid escape (\\) sequence");
  return { cp: value, next: cursor };
}

function literalMatcher(cp: number, insensitive: boolean): CharPredicate {
  if (cp > 0x10ffff) return () => false;
  if (!insensitive) return (c) => c === cp;
  const low = foldLower(cp);
  return (c) => c === cp || foldLower(c) === low;
}

export interface RegexMatchResult {
  readonly index: number;
  readonly groups: ReadonlyArray<string | undefined>;
}

/** Lockstep Thompson NFA / PikeVM implementing PostgreSQL POSIX ARE regular expressions. */
export class PosixRegex {
  readonly #instructions: Instruction[] = [{ kind: "match" }];
  readonly #start: number;
  readonly #slots: number;
  readonly #global: boolean;
  readonly #anchoredAtZero: boolean;
  readonly #preferEarlierStart: readonly boolean[];
  readonly groupCount: number;

  constructor(pattern: string, flags: string, allowGlobal = true) {
    if (pattern.length > MAX_PATTERN_CHARS)
      limitExceeded(`regular expression exceeds ${String(MAX_PATTERN_CHARS)} characters`);
    validateFlags(flags, allowGlobal);
    this.#global = flags.includes("g");
    const insensitive = flags.lastIndexOf("i") > flags.lastIndexOf("c");
    const quoteLiteral = flags.includes("q");
    const expanded = !quoteLiteral && flags.lastIndexOf("x") > flags.lastIndexOf("t");

    // Newline-sensitivity flags: last of n, m, p, w, s wins (default s).
    let newlineDot = false;
    let newlineAnchor = false;
    for (const ch of flags) {
      if (ch === "n" || ch === "m") {
        newlineDot = true;
        newlineAnchor = true;
      } else if (ch === "p") {
        newlineDot = true;
        newlineAnchor = false;
      } else if (ch === "w") {
        newlineDot = false;
        newlineAnchor = true;
      } else if (ch === "s") {
        newlineDot = false;
        newlineAnchor = false;
      }
    }

    let groups = 0;
    const preferEarlierStart: boolean[] = [false];
    let root: Node;

    if (quoteLiteral) {
      const children: Node[] = [];
      for (let i = 0; i < pattern.length;) {
        const cp = pattern.codePointAt(i) ?? 0;
        children.push({ kind: "character", matches: literalMatcher(cp, insensitive) });
        i += cp > 0xffff ? 2 : 1;
      }
      root = { kind: "sequence", children };
      this.#anchoredAtZero = false;
    } else {
      if (pattern.startsWith("***:") || pattern.startsWith("***="))
        unsupportedRegex("director prefix");

      let cursor = 0;

      const skipExpanded = (): void => {
        if (!expanded) return;
        while (cursor < pattern.length) {
          const ch = pattern[cursor];
          if (
            ch === " " ||
            ch === "\t" ||
            ch === "\n" ||
            ch === "\r" ||
            ch === "\f" ||
            ch === "\v"
          ) {
            cursor += 1;
          } else if (ch === "#") {
            while (cursor < pattern.length && pattern[cursor] !== "\n") cursor += 1;
          } else {
            break;
          }
        }
      };

      const parseEscapeChar = (
        inClass: boolean,
      ): {
        cp?: number;
        pred?: CharPredicate;
        assert?: (input: string, pos: number) => boolean;
        atZero?: true;
      } => {
        const escaped = pattern[cursor];
        if (escaped === undefined) invalidRegex("trailing backslash (\\)");
        const cp = pattern.codePointAt(cursor) ?? 0;
        cursor += cp > 0xffff ? 2 : 1;

        switch (escaped) {
          case "a":
            return { cp: 0x07 };
          case "b":
            return { cp: 0x08 };
          case "e":
            return { cp: 0x1b };
          case "f":
            return { cp: 0x0c };
          case "n":
            return { cp: 0x0a };
          case "r":
            return { cp: 0x0d };
          case "t":
            return { cp: 0x09 };
          case "v":
            return { cp: 0x0b };
          case "x": {
            const parsed = parseHexEscape(pattern, cursor);
            cursor = parsed.next;
            return { cp: parsed.cp };
          }
          case "u":
          case "U": {
            const width = escaped === "u" ? 4 : 8;
            if (cursor + width > pattern.length) invalidRegex("invalid escape (\\) sequence");
            let val = 0;
            for (let k = 0; k < width; k++) {
              const d = hexDigit(pattern[cursor + k] ?? "");
              if (d < 0) invalidRegex("invalid escape (\\) sequence");
              val = val * 16 + d;
            }
            cursor += width;
            return { cp: val };
          }
          case "0": {
            let val = 0;
            for (let k = 0; k < 2 && cursor < pattern.length; k++) {
              const c = pattern.charCodeAt(cursor);
              if (c < 48 || c > 55) break;
              val = val * 8 + (c - 48);
              cursor += 1;
            }
            return { cp: val };
          }
          case "d":
            return { pred: isDigit };
          case "D":
            return { pred: (c) => !isDigit(c) };
          case "s":
            return { pred: isSpace };
          case "S":
            return { pred: (c) => !isSpace(c) };
          case "w":
            return { pred: isWord };
          case "W":
            return { pred: (c) => !isWord(c) };
          default:
            break;
        }
        if (!inClass) {
          if (escaped === "A") return { assert: (_input, pos) => pos === 0, atZero: true };
          if (escaped === "Z") return { assert: (input, pos) => pos === input.length };
          if (escaped === "y") {
            return {
              assert: (input, pos) => {
                const prev = codePointBefore(input, pos);
                const next = pos < input.length ? (input.codePointAt(pos) ?? -1) : -1;
                return (prev >= 0 && isWord(prev)) !== (next >= 0 && isWord(next));
              },
            };
          }
          if (escaped === "m") {
            return {
              assert: (input, pos) => {
                const prev = codePointBefore(input, pos);
                const next = pos < input.length ? (input.codePointAt(pos) ?? -1) : -1;
                return !(prev >= 0 && isWord(prev)) && next >= 0 && isWord(next);
              },
            };
          }
          if (escaped === "M") {
            return {
              assert: (input, pos) => {
                const prev = codePointBefore(input, pos);
                const next = pos < input.length ? (input.codePointAt(pos) ?? -1) : -1;
                return prev >= 0 && isWord(prev) && !(next >= 0 && isWord(next));
              },
            };
          }
          if (escaped >= "1" && escaped <= "9") unsupportedRegex("backreference");
        }
        if ((cp >= 65 && cp <= 90) || (cp >= 97 && cp <= 122) || escaped === "0") {
          invalidRegex(`invalid escape \\${escaped}`);
        }
        return { cp };
      };

      const parseBracketClass = (): Node => {
        let negated = false;
        if (pattern[cursor] === "^") {
          negated = true;
          cursor += 1;
        }
        const preds: CharPredicate[] = [];
        const literals: number[] = [];
        const ranges: Array<readonly [number, number]> = [];
        let first = true;

        const readAtom = (): { cp?: number; pred?: CharPredicate } => {
          const two = pattern.slice(cursor, cursor + 2);
          if (two === "[." || two === "[=") {
            const delim = two === "[." ? ".]" : "=]";
            const closeInner = pattern.indexOf(delim, cursor + 2);
            if (closeInner < 0 || !pattern.includes("]", closeInner + 2))
              invalidRegex("brackets [] not balanced");
            unsupportedRegex("collating element or equivalence class");
          }
          if (two === "[:") {
            const end = pattern.indexOf(":]", cursor + 2);
            const name = end < 0 ? "" : pattern.slice(cursor + 2, end);
            const base = POSIX_PREDICATES[name];
            if (base === undefined) invalidRegex("invalid character class");
            cursor = end + 2;
            if (insensitive && (name === "lower" || name === "upper")) return { pred: isAlpha };
            return { pred: base };
          }
          if (pattern[cursor] === "\\") {
            cursor += 1;
            const esc = parseEscapeChar(true);
            return esc;
          }
          const cp = pattern.codePointAt(cursor) ?? 0;
          cursor += cp > 0xffff ? 2 : 1;
          return { cp };
        };

        while (cursor < pattern.length && (first || pattern[cursor] !== "]")) {
          first = false;
          const left = readAtom();
          if (
            pattern[cursor] === "-" &&
            cursor + 1 < pattern.length &&
            pattern[cursor + 1] !== "]"
          ) {
            if (left.cp === undefined) invalidRegex("invalid character range");
            cursor += 1;
            const right = readAtom();
            if (right.cp === undefined) invalidRegex("invalid character range");
            if (left.cp > right.cp) invalidRegex("invalid character range");
            ranges.push([left.cp, right.cp]);
          } else if (left.cp !== undefined) {
            literals.push(left.cp);
          } else if (left.pred !== undefined) {
            preds.push(left.pred);
          }
        }
        if (pattern[cursor++] !== "]") invalidRegex("brackets [] not balanced");
        if (literals.length === 0 && ranges.length === 0 && preds.length === 0)
          invalidRegex("empty character class");

        const litSet = new Set<number>();
        const litLowSet = insensitive ? new Set<number>() : null;
        for (const cp of literals) {
          if (cp > 0x10ffff) continue;
          litSet.add(cp);
          if (litLowSet !== null) litLowSet.add(foldLower(cp));
        }
        const matchesInner = (cp: number): boolean => {
          if (litSet.has(cp)) return true;
          if (litLowSet?.has(foldLower(cp))) return true;
          for (const range of ranges) {
            const lo = range[0];
            const hi = range[1];
            if (cp >= lo && cp <= hi) return true;
            if (insensitive) {
              const fl = foldLower(cp);
              if (fl >= lo && fl <= hi) return true;
              const fu = foldUpper(cp);
              if (fu >= lo && fu <= hi && foldLower(fu) === fl) return true;
            }
          }
          for (const pred of preds) {
            if (pred(cp)) return true;
          }
          return false;
        };

        if (negated) {
          return {
            kind: "character",
            matches: newlineDot
              ? (cp) => cp !== 10 && !matchesInner(cp)
              : (cp) => !matchesInner(cp),
          };
        }
        return { kind: "character", matches: matchesInner };
      };

      const sequence = (depth: number): Node => {
        const children: Node[] = [];
        for (;;) {
          skipExpanded();
          if (cursor >= pattern.length || pattern[cursor] === ")" || pattern[cursor] === "|") break;
          const current = pattern[cursor++];
          let node: Node;
          if (current === "(") {
            if (depth >= MAX_NESTING_DEPTH)
              limitExceeded("regular expression nesting limit exceeded");
            let capturing = true;
            if (pattern[cursor] === "?") {
              if (pattern.slice(cursor, cursor + 2) === "?:") {
                cursor += 2;
                capturing = false;
              } else {
                unsupportedRegex("lookaround or inline flag");
              }
            }
            const group = capturing ? ++groups : 0;
            const child = alternative(depth + 1);
            if (pattern[cursor++] !== ")") invalidRegex("parentheses () not balanced");
            node = capturing ? { kind: "group", child, group, endGroup: groups } : child;
          } else if (current === "[") {
            node = parseBracketClass();
          } else if (current === "^") {
            node = {
              kind: "assert",
              accepts: (input, position) =>
                position === 0 || (newlineAnchor && input.charCodeAt(position - 1) === 10),
              ...(newlineAnchor ? {} : { atZero: true as const }),
            };
          } else if (current === "$") {
            node = {
              kind: "assert",
              accepts: (input, position) =>
                position === input.length || (newlineAnchor && input.charCodeAt(position) === 10),
            };
          } else if (current === ".") {
            node = { kind: "character", matches: newlineDot ? (cp) => cp !== 10 : () => true };
          } else if (current === "\\") {
            const esc = parseEscapeChar(false);
            if (esc.assert !== undefined) {
              node = {
                kind: "assert",
                accepts: esc.assert,
                ...(esc.atZero ? { atZero: true as const } : {}),
              };
            } else if (esc.pred !== undefined) {
              node = { kind: "character", matches: esc.pred };
            } else if (esc.cp !== undefined) {
              node = { kind: "character", matches: literalMatcher(esc.cp, insensitive) };
            } else {
              invalidRegex("invalid escape (\\) sequence");
            }
          } else if (current === "*" || current === "+" || current === "?") {
            invalidRegex("quantifier operand invalid");
          } else if (
            current === "{" &&
            cursor < pattern.length &&
            isDigit(pattern.charCodeAt(cursor))
          ) {
            invalidRegex("quantifier operand invalid");
          } else {
            const point = pattern.codePointAt(cursor - 1) ?? 0;
            if (point > 0xffff) cursor += 1;
            node = { kind: "character", matches: literalMatcher(point, insensitive) };
          }

          skipExpanded();
          const quantifier = pattern[cursor];
          if (quantifier === "*" || quantifier === "+" || quantifier === "?") {
            cursor += 1;
            if (pattern[cursor] === "?") unsupportedRegex("non-greedy quantifier");
            const min = quantifier === "+" ? 1 : 0;
            const max = quantifier === "?" ? 1 : Infinity;
            if (node.kind === "group" && min === 0 && max > 1)
              preferEarlierStart[node.group] = true;
            node = {
              kind: "repeat",
              child: node,
              min,
              max,
            };
          } else if (
            quantifier === "{" &&
            cursor + 1 < pattern.length &&
            isDigit(pattern.charCodeAt(cursor + 1))
          ) {
            const match = /^\{(\d+)(?:,(\d*))?\}/u.exec(pattern.slice(cursor));
            if (match === null) invalidRegex("invalid repetition count(s)");
            const min = Number(match[1]);
            const max =
              match[2] === undefined ? min : match[2] === "" ? Infinity : Number(match[2]);
            if (min > MAX_REPEAT || (max !== Infinity && max > MAX_REPEAT) || min > max)
              invalidRegex("invalid repetition count(s)");
            cursor += match[0].length;
            if (pattern[cursor] === "?") unsupportedRegex("non-greedy quantifier");
            if (node.kind === "group" && min === 0 && max > 1)
              preferEarlierStart[node.group] = true;
            node = { kind: "repeat", child: node, min, max };
          }
          skipExpanded();
          const nextQuant = pattern[cursor] ?? "";
          if (
            nextQuant === "*" ||
            nextQuant === "+" ||
            nextQuant === "?" ||
            (nextQuant === "{" &&
              cursor + 1 < pattern.length &&
              isDigit(pattern.charCodeAt(cursor + 1)))
          )
            invalidRegex("quantifier operand invalid");
          children.push(node);
        }
        return { kind: "sequence", children };
      };

      const alternative = (depth: number): Node => {
        const children = [sequence(depth)];
        while (pattern[cursor] === "|") {
          cursor += 1;
          children.push(sequence(depth));
        }
        return children.length === 1 ? required(children[0]) : { kind: "alternative", children };
      };

      root = alternative(0);
      skipExpanded();
      if (cursor !== pattern.length) invalidRegex("parentheses () not balanced");
      const firstChild = root.kind === "sequence" ? root.children[0] : root;
      this.#anchoredAtZero = firstChild?.kind === "assert" && firstChild.atZero === true;
    }

    this.groupCount = groups;
    this.#preferEarlierStart = preferEarlierStart;
    this.#slots = 2 * (groups + 1);

    const emit = (instruction: Instruction): number => {
      if (this.#instructions.length >= MAX_STATES)
        limitExceeded("regular expression state limit exceeded");
      this.#instructions.push(instruction);
      return this.#instructions.length - 1;
    };

    const compile = (node: Node, next: number): number => {
      if (node.kind === "character" || node.kind === "assert") return emit({ ...node, next });
      if (node.kind === "group")
        return emit({
          kind: "save",
          slot: node.group * 2,
          clearUntil: node.endGroup * 2 + 1,
          next: compile(node.child, emit({ kind: "save", slot: node.group * 2 + 1, next })),
        });
      if (node.kind === "sequence")
        return node.children.reduceRight((start, child) => compile(child, start), next);
      if (node.kind === "alternative")
        return node.children.reduceRight((second, child, index) => {
          const first = compile(child, next);
          return index === node.children.length - 1
            ? first
            : emit({ kind: "split", first, second });
        }, next);
      let start = next;
      if (node.max === Infinity) {
        const loop: Instruction = { kind: "split", first: -1, second: next };
        start = emit(loop);
        loop.first = compile(node.child, start);
      } else {
        for (let index = node.min; index < node.max; index += 1)
          start = emit({ kind: "split", first: compile(node.child, start), second: start });
      }
      for (let index = 0; index < node.min; index += 1) start = compile(node.child, start);
      return start;
    };

    this.#start = compile(root, 0);
  }

  /** Fast O(N * S) lockstep Thompson NFA boolean match (zero per-character heap allocations). */
  test(input: string): boolean {
    if (input.length > MAX_TEXT_OUTPUT_BYTES)
      limitExceeded("regular expression input exceeds scalar size limit");
    const ins = this.#instructions;
    const nStates = ins.length;
    const seen = new Int32Array(nStates);
    const curr = new Int32Array(nStates);
    const next = new Int32Array(nStates);
    const epsStack = new Int32Array(nStates * 2 + 2);
    let currLen = 0;
    let gen = 0;

    const addClosure = (startPc: number, inputStr: string, pos: number): boolean => {
      let top = 0;
      epsStack[top++] = startPc;
      while (top > 0) {
        const pc = epsStack[--top] ?? 0;
        if (seen[pc] === gen) continue;
        seen[pc] = gen;
        const inst = ins[pc];
        if (inst === undefined) continue;
        if (inst.kind === "match") return true;
        if (inst.kind === "split") {
          epsStack[top++] = inst.second;
          epsStack[top++] = inst.first;
        } else if (inst.kind === "save") {
          epsStack[top++] = inst.next;
        } else if (inst.kind === "assert") {
          if (inst.accepts(inputStr, pos)) epsStack[top++] = inst.next;
        } else {
          curr[currLen++] = pc;
        }
      }
      return false;
    };

    const len = input.length;
    for (let pos = 0; ;) {
      gen += 1;
      const prevLen = currLen;
      currLen = 0;
      if (pos === 0 || !this.#anchoredAtZero) {
        if (addClosure(this.#start, input, pos)) return true;
      }
      for (let i = 0; i < prevLen; i++) {
        if (addClosure(next[i] ?? 0, input, pos)) return true;
      }
      if (pos >= len) return false;
      if (currLen === 0 && this.#anchoredAtZero) return false;
      const cp = input.codePointAt(pos) ?? 0;
      const step = cp > 0xffff ? 2 : 1;
      let nextLen = 0;
      for (let i = 0; i < currLen; i++) {
        const inst = ins[curr[i] ?? 0];
        if (inst?.kind === "character" && inst.matches(cp)) {
          next[nextLen++] = inst.next;
        }
      }
      currLen = nextLen;
      pos += step;
    }
  }

  /** Fast O(N * S) ungrouped leftmost-longest search (carried threads first -> each pc visited <= once per pos). */
  #execUngrouped(input: string, from: number): RegexMatchResult | null {
    const ins = this.#instructions;
    const nStates = ins.length;
    const bestStartAt = new Int32Array(nStates);
    const seenGen = new Int32Array(nStates);
    const activePcs = new Int32Array(nStates);
    const nextPcs = new Int32Array(nStates);
    const nextStarts = new Int32Array(nStates);
    const epsPcs: number[] = [];
    const epsStarts: number[] = [];
    let activeLen = 0;
    let nextLen = 0;
    let gen = 0;
    let bestStart = -1;
    let bestEnd = -1;
    let workSteps = 0;

    const addClosure = (startPc: number, threadStart: number, pos: number): void => {
      if (bestStart >= 0 && threadStart > bestStart) return;
      if (seenGen[startPc] === gen) return;
      epsPcs.length = 0;
      epsStarts.length = 0;
      epsPcs.push(startPc);
      epsStarts.push(threadStart);
      while (epsPcs.length > 0) {
        if (++workSteps > MAX_WORK_STEPS)
          limitExceeded("regular expression match work limit exceeded");
        const pc = epsPcs.pop() ?? 0;
        const st = epsStarts.pop() ?? 0;
        if (seenGen[pc] === gen) continue;
        seenGen[pc] = gen;
        bestStartAt[pc] = st;
        const inst = ins[pc];
        if (inst === undefined) continue;
        if (inst.kind === "character") {
          activePcs[activeLen++] = pc;
        } else if (inst.kind === "match") {
          if (bestStart < 0 || st < bestStart || (st === bestStart && pos > bestEnd)) {
            bestStart = st;
            bestEnd = pos;
          }
        } else if (inst.kind === "split") {
          epsPcs.push(inst.second, inst.first);
          epsStarts.push(st, st);
        } else if (inst.kind === "save") {
          epsPcs.push(inst.next);
          epsStarts.push(st);
        } else if (inst.accepts(input, pos)) {
          epsPcs.push(inst.next);
          epsStarts.push(st);
        }
      }
    };

    const len = input.length;
    for (let pos = from; ;) {
      gen += 1;
      activeLen = 0;
      // Expand carried threads (already in non-decreasing start order) BEFORE fresh start
      // so the first arrival at every instruction has the minimum possible start -> O(N * S).
      for (let i = 0; i < nextLen; i++) {
        addClosure(nextPcs[i] ?? 0, nextStarts[i] ?? 0, pos);
      }
      if (bestStart < 0 && (pos === 0 || !this.#anchoredAtZero)) {
        addClosure(this.#start, pos, pos);
      }
      if (bestStart >= 0 && activeLen === 0) break;
      if (pos >= len) break;
      if (activeLen === 0 && this.#anchoredAtZero) break;
      const cp = input.codePointAt(pos) ?? 0;
      const step = cp > 0xffff ? 2 : 1;
      nextLen = 0;
      for (let i = 0; i < activeLen; i++) {
        const pc = activePcs[i] ?? 0;
        const st = bestStartAt[pc] ?? 0;
        if (bestStart >= 0 && st > bestStart) continue;
        const inst = ins[pc];
        if (inst?.kind === "character" && inst.matches(cp)) {
          nextPcs[nextLen] = inst.next;
          nextStarts[nextLen] = st;
          nextLen += 1;
        }
      }
      pos += step;
    }

    if (bestStart < 0) return null;
    return { index: bestStart, groups: [input.slice(bestStart, bestEnd)] };
  }

  /** Lockstep PikeVM with exact POSIX/PG leftmost-longest capture-group semantics and O(N * S) start pruning. */
  #execGrouped(input: string, from: number): RegexMatchResult | null {
    const ins = this.#instructions;
    const nStates = ins.length;
    const slots = this.#slots;
    const bestAtPos = new Array<number[] | undefined>(nStates);
    const activePcs: number[] = [];
    let nextPcs: number[] = [];
    let nextCaps: number[][] = [];
    const matchState: { best: number[] | null } = { best: null };
    let workSteps = 0;

    const addClosure = (startPc: number, startCaps: number[], pos: number): void => {
      const workPcs: number[] = [startPc];
      const workCaps: number[][] = [startCaps];
      while (workPcs.length > 0) {
        if (++workSteps > MAX_WORK_STEPS)
          limitExceeded("regular expression match work limit exceeded");
        const pc = workPcs.pop() ?? 0;
        const caps = workCaps.pop();
        if (caps === undefined) continue;
        const threadStart = caps[0] ?? 0;
        if (matchState.best !== null && threadStart > (matchState.best[0] ?? 0)) continue;
        const existing = bestAtPos[pc];
        if (existing !== undefined) {
          if (threadStart > (existing[0] ?? 0)) continue;
          if (!preferredThread(caps, existing, this.#preferEarlierStart)) continue;
          bestAtPos[pc] = caps;
        } else {
          bestAtPos[pc] = caps;
          const inst = ins[pc];
          if (inst?.kind === "character") activePcs.push(pc);
        }
        const inst = ins[pc];
        if (inst === undefined) continue;
        if (inst.kind === "match") {
          const candidate = caps.slice();
          candidate[1] = pos;
          if (
            matchState.best === null ||
            preferredCaptures(candidate, matchState.best, this.#preferEarlierStart)
          )
            matchState.best = candidate;
        } else if (inst.kind === "split") {
          workPcs.push(inst.second);
          workCaps.push(caps);
          workPcs.push(inst.first);
          workCaps.push(caps);
        } else if (inst.kind === "save") {
          const updated = caps.slice();
          updated[inst.slot] = pos;
          if (inst.clearUntil !== undefined) {
            for (let s = inst.slot + 1; s <= inst.clearUntil; s++) updated[s] = -1;
          }
          workPcs.push(inst.next);
          workCaps.push(updated);
        } else if (inst.kind === "assert") {
          if (inst.accepts(input, pos)) {
            workPcs.push(inst.next);
            workCaps.push(caps);
          }
        }
      }
    };

    const len = input.length;
    for (let pos = from; ;) {
      bestAtPos.fill(undefined);
      activePcs.length = 0;
      // Expand carried threads (ascending start order) BEFORE fresh start so later starts
      // never re-expand states already reached by an earlier start.
      for (let i = 0; i < nextPcs.length; i++) {
        const npc = nextPcs[i];
        const ncaps = nextCaps[i];
        if (npc !== undefined && ncaps !== undefined) addClosure(npc, ncaps, pos);
      }
      if (matchState.best === null && (pos === 0 || !this.#anchoredAtZero)) {
        const fresh = new Array<number>(slots).fill(-1);
        fresh[0] = pos;
        addClosure(this.#start, fresh, pos);
      }
      if (matchState.best !== null && activePcs.length === 0) break;
      if (pos >= len) break;
      if (activePcs.length === 0 && this.#anchoredAtZero) break;
      const cp = input.codePointAt(pos) ?? 0;
      const step = cp > 0xffff ? 2 : 1;
      const outPcs: number[] = [];
      const outCaps: number[][] = [];
      for (const pc of activePcs) {
        const caps = bestAtPos[pc];
        if (caps === undefined) continue;
        if (matchState.best !== null && (caps[0] ?? 0) > (matchState.best[0] ?? 0)) continue;
        const inst = ins[pc];
        if (inst?.kind === "character" && inst.matches(cp)) {
          outPcs.push(inst.next);
          outCaps.push(caps);
        }
      }
      nextPcs = outPcs;
      nextCaps = outCaps;
      pos += step;
    }

    const best = matchState.best;
    if (best === null) return null;
    const groups: Array<string | undefined> = [];
    for (let group = 0; group < best.length; group += 2) {
      const begin = best[group] ?? -1;
      const end = best[group + 1] ?? -1;
      groups.push(begin < 0 || end < 0 ? undefined : input.slice(begin, end));
    }
    return { index: best[0] ?? 0, groups };
  }

  exec(input: string, from = 0): RegexMatchResult | null {
    if (input.length > MAX_TEXT_OUTPUT_BYTES)
      limitExceeded("regular expression input exceeds scalar size limit");
    return this.groupCount === 0
      ? this.#execUngrouped(input, from)
      : this.#execGrouped(input, from);
  }

  replace(input: string, replacement: string): string {
    if (input.length > MAX_TEXT_OUTPUT_BYTES)
      limitExceeded("regular expression input exceeds scalar size limit");
    const parts: string[] = [];
    let cursor = 0;
    let from = 0;
    let length = 0;
    const append = (part: string): void => {
      length += part.length;
      if (length > MAX_TEXT_OUTPUT_BYTES)
        limitExceeded("regexp_replace result exceeds maximum allowed text size");
      parts.push(part);
    };
    const expandReplacement = (groups: ReadonlyArray<string | undefined>): string => {
      let out = "";
      for (let i = 0; i < replacement.length; i++) {
        const ch = replacement[i] ?? "";
        if (ch === "\\" && i + 1 < replacement.length) {
          const next = replacement[++i] ?? "";
          if (next === "&") {
            out += groups[0] ?? "";
          } else if (next === "\\") {
            out += "\\";
          } else if (next >= "1" && next <= "9") {
            out += groups[Number(next)] ?? "";
          } else {
            // PostgreSQL preserves the backslash for unrecognized escape sequences (\0, \x, etc.).
            out += `\\${next}`;
          }
        } else {
          out += ch;
        }
      }
      return out;
    };
    for (;;) {
      const found = this.exec(input, from);
      if (found === null) break;
      const matched = found.groups[0] ?? "";
      append(input.slice(cursor, found.index));
      append(expandReplacement(found.groups));
      cursor = found.index + matched.length;
      if (!this.#global) break;
      if (matched.length === 0) {
        if (cursor === input.length) break;
        const point = input.codePointAt(cursor);
        from = cursor + (point !== undefined && point > 0xffff ? 2 : 1);
      } else {
        from = cursor;
      }
    }
    append(input.slice(cursor));
    return parts.join("");
  }
}

/**
 * Translates a PostgreSQL `SIMILAR TO` pattern into an anchored POSIX regular expression,
 * matching PostgreSQL's `similar_to_escape` rules:
 * - Trailing escape character is silently dropped.
 * - `<escape>"` is skipped (SQL substring capture delimiter).
 * - `<escape><ch>` emits `\<ch>` (interpreted by the POSIX ARE engine).
 */
export function compileSimilarTo(pattern: string, escapeChar: string): PosixRegex {
  if (pattern.length > MAX_PATTERN_CHARS)
    limitExceeded(`SIMILAR TO pattern exceeds ${String(MAX_PATTERN_CHARS)} characters`);
  const esc = escapeChar;
  const escLen = esc.length;
  let out = "^(?:";
  let inClass = false;
  let i = 0;
  while (i < pattern.length) {
    const ch = pattern[i] ?? "";
    if (escLen > 0 && pattern.startsWith(esc, i)) {
      i += escLen;
      if (i >= pattern.length) break;
      const cp = pattern.codePointAt(i);
      const lit = cp === undefined ? "" : String.fromCodePoint(cp);
      i += lit.length;
      if (!inClass && lit === '"') continue;
      out += `\\${lit}`;
      continue;
    }
    if (inClass) {
      if (pattern.slice(i, i + 2) === "[:") {
        const end = pattern.indexOf(":]", i + 2);
        if (end >= 0) {
          out += pattern.slice(i, end + 2);
          i = end + 2;
          continue;
        }
      }
      if (ch === "]") {
        inClass = false;
        out += "]";
        i += 1;
        continue;
      }
      if (ch === "\\") {
        out += "\\\\";
        i += 1;
        continue;
      }
      const cp = pattern.codePointAt(i);
      const lit = cp === undefined ? "" : String.fromCodePoint(cp);
      out += lit;
      i += lit.length;
      continue;
    }
    if (ch === "[") {
      inClass = true;
      out += "[";
      i += 1;
      if (pattern[i] === "^") {
        out += "^";
        i += 1;
      }
      if (pattern[i] === "]") {
        out += "]";
        i += 1;
      }
      continue;
    }
    if (ch === "(") {
      out += "(?:";
      i += 1;
    } else if (ch === "%") {
      out += ".*";
      i += 1;
    } else if (ch === "_") {
      out += ".";
      i += 1;
    } else if (ch === "." || ch === "^" || ch === "$" || ch === "\\") {
      out += `\\${ch}`;
      i += 1;
    } else {
      const cp = pattern.codePointAt(i);
      const lit = cp === undefined ? "" : String.fromCodePoint(cp);
      out += lit;
      i += lit.length;
    }
  }
  out += ")$";
  return new PosixRegex(out, "", false);
}

/** Compiles `regex_match`, `regexp_substr`, and `regexp_replace` scalar kernels. */
export function compileRegex(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  let cachedPattern: string | undefined;
  let cachedFlags: string | undefined;
  let cachedRegex: PosixRegex | undefined;
  const getRegex = (pattern: string, flags: string, allowGlobal: boolean): PosixRegex => {
    if (cachedRegex !== undefined && cachedPattern === pattern && cachedFlags === flags)
      return cachedRegex;
    const compiled = new PosixRegex(pattern, flags, allowGlobal);
    cachedPattern = pattern;
    cachedFlags = flags;
    cachedRegex = compiled;
    return compiled;
  };

  if (fn === "regex_match") {
    const [srcArg, patArg, flagArg] = args;
    if (srcArg === undefined || patArg === undefined || flagArg === undefined)
      throw new TypeError("regex_match expects 3 arguments");
    const out = arena.flat({ kind: "bool" });
    return {
      type: { kind: "bool" },
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const s = srcArg.evaluate(batch, rows);
        const p = patArg.evaluate(batch, rows);
        const f = flagArg.evaluate(batch, rows);
        const values = (out.vector.data as { values: Uint8Array }).values;
        let nulls = false;
        const count = countIn(rows, batch.length);
        const idx = rowsIn(rows);
        for (let k = 0; k < count; k++) {
          const row = idx[k] ?? 0;
          if (!isValidSlot(s, row) || !isValidSlot(p, row) || !isValidSlot(f, row)) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          const regex = getRegex(readText(p, row), readText(f, row), false);
          values[row] = regex.test(readText(s, row)) ? 1 : 0;
          setValidity(out.validity, row, true);
        }
        out.vector.length = batch.length;
        out.vector.validity = nulls ? out.validity : null;
        return out.vector;
      },
    };
  }

  if (fn === "regexp_substr") {
    const [srcArg, patArg] = args;
    if (srcArg === undefined || patArg === undefined)
      throw new TypeError("regexp_substr expects 2 arguments");
    const out = new VarlenTextOut(type, arena);
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const s = srcArg.evaluate(batch, rows);
        const p = patArg.evaluate(batch, rows);
        return out.build(batch.length, rows, "regexp_substr", (row) => {
          if (!isValidSlot(s, row) || !isValidSlot(p, row)) return null;
          const regex = getRegex(readText(p, row), "", false);
          const found = regex.exec(readText(s, row));
          if (found === null) return null;
          // PostgreSQL SUBSTRING(text FROM pattern): returns group 1 if present, else full match.
          const selected = regex.groupCount > 0 ? found.groups[1] : found.groups[0];
          return selected ?? null;
        });
      },
    };
  }

  if (fn === "regexp_replace") {
    const [srcArg, patArg, repArg, flagArg] = args;
    if (srcArg === undefined || patArg === undefined || repArg === undefined)
      throw new TypeError("regexp_replace expects 3 or 4 arguments");
    const out = new VarlenTextOut(type, arena);
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const s = srcArg.evaluate(batch, rows);
        const p = patArg.evaluate(batch, rows);
        const r = repArg.evaluate(batch, rows);
        const f = flagArg?.evaluate(batch, rows);
        return out.build(batch.length, rows, "regexp_replace", (row) => {
          if (
            !isValidSlot(s, row) ||
            !isValidSlot(p, row) ||
            !isValidSlot(r, row) ||
            (f !== undefined && !isValidSlot(f, row))
          )
            return null;
          const flags = f === undefined ? "" : readText(f, row);
          const regex = getRegex(readText(p, row), flags, true);
          return regex.replace(readText(s, row), readText(r, row));
        });
      },
    };
  }

  throw new TypeError(`Unknown regex kernel: ${fn}`);
}
