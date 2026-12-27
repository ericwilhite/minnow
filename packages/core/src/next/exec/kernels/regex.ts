/**
 * Self-contained POSIX regular expression and SIMILAR TO scalar kernels for 1.0 execution.
 *
 * Implements PostgreSQL ARE semantics: leftmost-longest POSIX alternation, UTF-8 POSIX character
 * classes, capture groups, lockstep Thompson NFA / PikeVM execution (linear in input length with
 * zero exponential backtracking), and governor-charged `VarlenTextOut` outputs with PostgreSQL
 * SQLSTATEs (`2201B`, `22023`, `54000`, `0A000`).
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import { DECLINED, IS_NULL, TextColumn, varlenBound, type JsonRowWriter } from "./json-parts.js";
import { GAVE_UP, RegexBytes, type TableMemory } from "./regex-dfa.js";
import { copyRun } from "./text-bytes.js";
import { MAX_TEXT_OUTPUT_BYTES, readText, VarlenTextOut } from "./text.js";
import {
  ascendingSelection,
  countIn,
  ExpressionMemoryError,
  isValidSlot,
  rowsIn,
  setValidity,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const MAX_NESTING_DEPTH = 64;
/** A dictionary entry not matched yet. */
const UNKNOWN = 2;
const MAX_PATTERN_CHARS = 16_384;
const MAX_STATES = 65_536;
const MAX_REPEAT = 255;
const MAX_WORK_STEPS = 200_000_000;
/** Values the NFA answers before a pattern gets tables of its own. */
const FEW_VALUES = 8;

const ALPHA_NON_ASCII = /^\p{L}$/u;
const LOWER_NON_ASCII = /^[\p{Ll}\p{Lt}]$/u;
const UPPER_NON_ASCII = /^[\p{Lu}\p{Lt}]$/u;
const TITLECASE_NON_ASCII = /^\p{Lt}$/u;
const PUNCT_NON_ASCII = /^[\p{P}\p{S}\p{Cf}]$/u;
const NON_CTRL_NON_ASCII = /^(?:\P{C}|\p{Cf})$/u;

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
  if (cp >= 0x21 && cp <= 0x7e) return true;
  if (cp < 0x80) return false;
  return !isSpace(cp) && NON_CTRL_NON_ASCII.test(String.fromCodePoint(cp));
}

function isPrint(cp: number): boolean {
  return cp === 0x20 || isGraph(cp);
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

export type CharPredicate = (cp: number) => boolean;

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

export type Node =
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

export type Instruction =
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

interface SubNfa {
  readonly instructions: readonly Instruction[];
  readonly start: number;
  readonly revEdges: ReadonlyArray<readonly number[]>;
}

function nodeHasGroup(node: Node): boolean {
  switch (node.kind) {
    case "character":
    case "assert":
      return false;
    case "group":
      return true;
    case "repeat":
      return nodeHasGroup(node.child);
    case "sequence":
    case "alternative":
      return node.children.some(nodeHasGroup);
  }
}

/** A part every match of which has the same number of characters: one, or none. */
const fixedWidth = ({ kind }: Node): boolean => kind === "character" || kind === "assert";

/**
 * The tree PostgreSQL divides a match by. Its parser (`parsebranch` in regcomp.c) keeps neighbours
 * without a group as one part of a sequence, and that part takes the longest text it can as a
 * whole: in `a*(?:ab)?(b)?` the first two take "ab" together, where one by one `a*` would take "a"
 * and leave "b" to the group. A part repeated `{0}` matches nothing, sets no group, and does not
 * stand between its neighbours.
 *
 * Only neighbours between two parts whose width varies are joined. Beside a part of fixed width
 * the longest whole and the longest first part are the same division.
 */
function joinUngrouped(node: Node): Node {
  switch (node.kind) {
    case "character":
    case "assert":
      return node;
    case "group":
    case "repeat":
      return { ...node, child: joinUngrouped(node.child) };
    case "alternative":
      return { kind: "alternative", children: node.children.map(joinUngrouped) };
    case "sequence": {
      const children: Node[] = [];
      let run: Node[] = [];
      const endRun = (): void => {
        const fixed = run.map(fixedWidth),
          first = fixed.indexOf(false),
          last = fixed.lastIndexOf(false);
        const joined: Node = { kind: "sequence", children: run.slice(first, last + 1) };
        const parts =
          first === last ? run : run.slice(0, first).concat(joined, run.slice(last + 1));
        for (const part of parts) children.push(part);
        run = [];
      };
      for (const part of node.children) {
        if (part.kind === "repeat" && part.max === 0) continue;
        const joined = joinUngrouped(part);
        if (nodeHasGroup(joined)) {
          endRun();
          children.push(joined);
        } else run.push(joined);
      }
      endRun();
      return { kind: "sequence", children };
    }
  }
}

function compileNfa(
  root: Node,
  withGroups: boolean,
): { readonly instructions: Instruction[]; readonly start: number } {
  const instructions: Instruction[] = [{ kind: "match" }];
  const emit = (instruction: Instruction): number => {
    if (instructions.length >= MAX_STATES) limitExceeded("regular expression state limit exceeded");
    instructions.push(instruction);
    return instructions.length - 1;
  };
  const compile = (node: Node, next: number): number => {
    if (node.kind === "character" || node.kind === "assert") return emit({ ...node, next });
    if (node.kind === "group")
      return withGroups
        ? emit({
            kind: "save",
            slot: node.group * 2,
            clearUntil: node.endGroup * 2 + 1,
            next: compile(node.child, emit({ kind: "save", slot: node.group * 2 + 1, next })),
          })
        : compile(node.child, next);
    if (node.kind === "sequence")
      return node.children.reduceRight((start, child) => compile(child, start), next);
    if (node.kind === "alternative")
      return node.children.reduceRight((second, child, index) => {
        const first = compile(child, next);
        return index === node.children.length - 1 ? first : emit({ kind: "split", first, second });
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
  return { instructions, start: compile(root, 0) };
}

function compileSubNfa(root: Node): SubNfa {
  const { instructions, start } = compileNfa(root, false);
  const revEdges: number[][] = Array.from({ length: instructions.length }, () => []);
  for (let pc = 0; pc < instructions.length; pc++) {
    const inst = instructions[pc];
    if (inst === undefined || inst.kind === "match") continue;
    if (inst.kind === "split") {
      revEdges[inst.first]?.push(pc);
      revEdges[inst.second]?.push(pc);
    } else {
      revEdges[inst.next]?.push(pc);
    }
  }
  return { instructions, start, revEdges };
}

interface ForwardScratch {
  readonly seen: Int32Array;
  readonly curr: Int32Array;
  readonly next: Int32Array;
  readonly epsStack: Int32Array;
  gen: number;
}

function makeForwardScratch(nStates: number): ForwardScratch {
  return {
    seen: new Int32Array(nStates),
    curr: new Int32Array(nStates),
    next: new Int32Array(nStates),
    epsStack: new Int32Array(nStates * 2 + 2),
    gen: 0,
  };
}

interface LiveStateMask {
  readonly live: Uint32Array;
  readonly base: number;
  readonly words: number;
}

const MAX_LIVE_MASK_WORDS = 4_000_000;

/**
 * Single O(M * S) backward Thompson NFA pass computing, for every position `pos` in `[begin, end]`,
 * the exact bitset of `nfa` states that can reach `match` at some `mid >= pos` where `canRest` holds
 * (or any `mid <= end` when `canRest === null`).
 *
 * Intersecting forward greedy `*` scans with this bitset guarantees that every live state reached at
 * position `p` can extend to a valid completion `mid >= p`, so no character is ever re-scanned across
 * iterations -> strictly O(M * S) total work even on `(.*z|.)*` or `(a[^z]*z|a)*`.
 */
function backwardLiveMask(
  nfa: SubNfa,
  input: string,
  begin: number,
  end: number,
  canRest: Uint8Array | null,
  budget: { steps: number },
): LiveStateMask | null {
  const ins = nfa.instructions;
  const nStates = ins.length;
  const words = (nStates + 31) >>> 5;
  const span = end - begin;
  if ((span + 1) * words > MAX_LIVE_MASK_WORDS) return null;
  const live = new Uint32Array((span + 1) * words);
  const rev = nfa.revEdges;
  const seen = new Int32Array(nStates);
  const curr = new Int32Array(nStates);
  const next = new Int32Array(nStates);
  const epsStack = new Int32Array(nStates * 2 + 2);
  let gen = 0;
  let currLen = 0;

  const addRevClosure = (startPc: number, pos: number, rowBase: number): void => {
    let top = 0;
    epsStack[top++] = startPc;
    while (top > 0) {
      if (++budget.steps > MAX_WORK_STEPS)
        limitExceeded("regular expression match work limit exceeded");
      const pc = epsStack[--top] ?? 0;
      if (seen[pc] === gen) continue;
      seen[pc] = gen;
      live[rowBase + (pc >>> 5)] = (live[rowBase + (pc >>> 5)] ?? 0) | (1 << (pc & 31));
      const preds = rev[pc];
      if (preds === undefined) continue;
      for (const prevPc of preds) {
        const inst = ins[prevPc];
        if (inst === undefined) continue;
        if (inst.kind === "character") {
          curr[currLen++] = prevPc;
        } else if (inst.kind === "assert") {
          if (inst.accepts(input, pos)) epsStack[top++] = prevPc;
        } else {
          epsStack[top++] = prevPc;
        }
      }
    }
  };

  gen = 1;
  if (canRest === null || canRest[span] === 1) addRevClosure(0, end, span * words);
  for (let pos = end; pos > begin;) {
    const cp = codePointBefore(input, pos);
    const step = cp > 0xffff ? 2 : 1;
    const prevPos = pos - step;
    if (prevPos < begin) break;
    let nextLen = 0;
    for (let i = 0; i < currLen; i++) {
      const pc = curr[i] ?? 0;
      const inst = ins[pc];
      if (inst?.kind === "character" && inst.matches(cp)) {
        next[nextLen++] = pc;
      }
    }
    pos = prevPos;
    gen += 1;
    currLen = 0;
    const rel = pos - begin;
    const rowBase = rel * words;
    if (canRest === null || canRest[rel] === 1) addRevClosure(0, pos, rowBase);
    for (let i = 0; i < nextLen; i++) {
      addRevClosure(next[i] ?? 0, pos, rowBase);
    }
  }
  return { live, base: begin, words };
}

function forwardReachList(
  nfa: SubNfa,
  input: string,
  begin: number,
  end: number,
  budget: { steps: number },
  scratch?: ForwardScratch,
  liveMask?: LiveStateMask | null,
): number[] {
  const reached: number[] = [];
  const ins = nfa.instructions;
  const nStates = ins.length;
  const sc = scratch ?? makeForwardScratch(nStates);
  const { seen, curr, next, epsStack } = sc;
  const live = liveMask?.live ?? null;
  const liveBase = liveMask?.base ?? 0;
  const liveWords = liveMask?.words ?? 0;
  let currLen = 0;

  const addClosure = (startPc: number, pos: number): boolean => {
    const rowBase = live !== null ? (pos - liveBase) * liveWords : 0;
    let top = 0;
    epsStack[top++] = startPc;
    let matched = false;
    while (top > 0) {
      if (++budget.steps > MAX_WORK_STEPS)
        limitExceeded("regular expression match work limit exceeded");
      const pc = epsStack[--top] ?? 0;
      if (seen[pc] === sc.gen) continue;
      if (live !== null && ((live[rowBase + (pc >>> 5)] ?? 0) & (1 << (pc & 31))) === 0) continue;
      seen[pc] = sc.gen;
      const inst = ins[pc];
      if (inst === undefined) continue;
      if (inst.kind === "match") {
        matched = true;
      } else if (inst.kind === "split") {
        epsStack[top++] = inst.second;
        epsStack[top++] = inst.first;
      } else if (inst.kind === "save") {
        epsStack[top++] = inst.next;
      } else if (inst.kind === "assert") {
        if (inst.accepts(input, pos)) epsStack[top++] = inst.next;
      } else {
        curr[currLen++] = pc;
      }
    }
    return matched;
  };

  sc.gen += 1;
  if (sc.gen >= 0x7fffffff) {
    seen.fill(0);
    sc.gen = 1;
  }
  if (addClosure(nfa.start, begin)) reached.push(begin);
  for (let pos = begin; pos < end && currLen > 0;) {
    const cp = input.codePointAt(pos) ?? 0;
    const step = cp > 0xffff ? 2 : 1;
    let nextLen = 0;
    for (let i = 0; i < currLen; i++) {
      const inst = ins[curr[i] ?? 0];
      if (inst?.kind === "character" && inst.matches(cp)) {
        next[nextLen++] = inst.next;
      }
    }
    pos += step;
    if (pos > end) break;
    sc.gen += 1;
    if (sc.gen >= 0x7fffffff) {
      seen.fill(0);
      sc.gen = 1;
    }
    currLen = 0;
    let matched = false;
    for (let i = 0; i < nextLen; i++) {
      if (addClosure(next[i] ?? 0, pos)) matched = true;
    }
    if (matched) reached.push(pos);
  }
  return reached;
}

function backwardReach(
  nfa: SubNfa,
  input: string,
  begin: number,
  end: number,
  budget: { steps: number },
): Uint8Array {
  const span = end - begin;
  const reached = new Uint8Array(span + 1);
  const ins = nfa.instructions;
  const rev = nfa.revEdges;
  const nStates = ins.length;
  const seen = new Int32Array(nStates);
  const curr = new Int32Array(nStates);
  const next = new Int32Array(nStates);
  const epsStack = new Int32Array(nStates * 2 + 2);
  let gen = 0;
  let currLen = 0;

  const addRevClosure = (startPc: number, pos: number): boolean => {
    let top = 0;
    epsStack[top++] = startPc;
    let hitStart = false;
    while (top > 0) {
      if (++budget.steps > MAX_WORK_STEPS)
        limitExceeded("regular expression match work limit exceeded");
      const pc = epsStack[--top] ?? 0;
      if (seen[pc] === gen) continue;
      seen[pc] = gen;
      if (pc === nfa.start) hitStart = true;
      const preds = rev[pc];
      if (preds === undefined) continue;
      for (const prevPc of preds) {
        const inst = ins[prevPc];
        if (inst === undefined) continue;
        if (inst.kind === "character") {
          curr[currLen++] = prevPc;
        } else if (inst.kind === "assert") {
          if (inst.accepts(input, pos)) epsStack[top++] = prevPc;
        } else {
          epsStack[top++] = prevPc;
        }
      }
    }
    return hitStart;
  };

  gen = 1;
  if (addRevClosure(0, end)) reached[span] = 1;
  for (let pos = end; pos > begin && currLen > 0;) {
    const cp = codePointBefore(input, pos);
    const step = cp > 0xffff ? 2 : 1;
    const prevPos = pos - step;
    if (prevPos < begin) break;
    let nextLen = 0;
    for (let i = 0; i < currLen; i++) {
      const pc = curr[i] ?? 0;
      const inst = ins[pc];
      if (inst?.kind === "character" && inst.matches(cp)) {
        next[nextLen++] = pc;
      }
    }
    pos = prevPos;
    gen += 1;
    currLen = 0;
    let hitStart = false;
    for (let i = 0; i < nextLen; i++) {
      if (addRevClosure(next[i] ?? 0, pos)) hitStart = true;
    }
    if (hitStart) reached[pos - begin] = 1;
  }
  return reached;
}

function matchesSpan(
  nfa: SubNfa,
  input: string,
  begin: number,
  end: number,
  budget: { steps: number },
): boolean {
  const reached = forwardReachList(nfa, input, begin, end, budget);
  return reached.length > 0 && reached[reached.length - 1] === end;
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
  return { cp: value, next: cursor };
}

function literalMatcher(cp: number, insensitive: boolean): CharPredicate {
  if (cp > 0x10ffff) return () => false;
  if (!insensitive) return (c) => c === cp;
  const low = foldLower(cp);
  return (c) => c === cp || foldLower(c) === low;
}

interface RegexMatchResult {
  readonly index: number;
  readonly groups: ReadonlyArray<string | undefined>;
}

/**
 * Lockstep Thompson NFA / PikeVM implementing PostgreSQL POSIX ARE regular expressions. It defines
 * what a pattern matches; `bytes` gives the same answers faster, or none.
 */
export class PosixRegex {
  readonly #instructions: Instruction[];
  readonly #start: number;
  readonly #slots: number;
  readonly global: boolean;
  readonly #anchoredAtZero: boolean;
  readonly #root: Node;
  readonly #subNfaCache = new WeakMap<Node, SubNfa>();
  readonly groupCount: number;

  constructor(pattern: string, flags: string, allowGlobal = true) {
    if (pattern.length > MAX_PATTERN_CHARS)
      limitExceeded(`regular expression exceeds ${String(MAX_PATTERN_CHARS)} characters`);
    validateFlags(flags, allowGlobal);
    this.global = flags.includes("g");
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
          case "B":
            return { cp: 0x5c };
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
            if (val > 0x7ffffffe) invalidRegex("invalid escape (\\) sequence");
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
    if (groups > 0) root = joinUngrouped(root);
    this.#root = root;
    this.#slots = 2 * (groups + 1);
    const compiled = compileNfa(root, true);
    this.#instructions = compiled.instructions;
    this.#start = compiled.start;
  }

  #bytes: RegexBytes | null = null;
  #values = 0;
  /** The pattern over the bytes of values, or null when `test`, `exec` and `replace` must answer. */
  bytes(memory: TableMemory): RegexBytes | null {
    if (this.#bytes === null) {
      if (++this.#values <= FEW_VALUES) return null;
      this.#bytes = new RegexBytes(
        {
          root: this.#root,
          groupCount: this.groupCount,
          anchored: this.#anchoredAtZero,
          compile: (node) => compileNfa(node, false),
          isWord,
        },
        memory,
      );
    }
    return this.#bytes.usable ? this.#bytes : null;
  }
  release(): void {
    this.#bytes?.release();
  }

  /** `test`'s scratch, allocated on first use and reused by every later call. */
  #testSeen: Int32Array | null = null;
  #testCurr: Int32Array | null = null;
  #testNext: Int32Array | null = null;
  #testStack: Int32Array | null = null;
  /** `test`'s visit generation: grows across calls, so `#testSeen` never needs clearing. */
  #testGen = 0;

  /** Fast O(N * S) lockstep Thompson NFA boolean match (no heap allocation per call once warm). */
  test(input: string): boolean {
    if (input.length > MAX_TEXT_OUTPUT_BYTES)
      limitExceeded("regular expression input exceeds scalar size limit");
    const ins = this.#instructions;
    const nStates = ins.length;
    let seen = this.#testSeen;
    if (seen === null) {
      seen = this.#testSeen = new Int32Array(nStates);
      this.#testGen = 0;
    } else if (this.#testGen > 0x3fff_ffff - input.length - 2) {
      seen.fill(0);
      this.#testGen = 0;
    }
    const curr = (this.#testCurr ??= new Int32Array(nStates));
    const next = (this.#testNext ??= new Int32Array(nStates));
    const epsStack = (this.#testStack ??= new Int32Array(nStates * 2 + 2));
    const start = this.#start;
    const anchored = this.#anchoredAtZero;
    let currLen = 0;
    let gen = this.#testGen;
    try {
      const len = input.length;
      for (let pos = 0; ;) {
        gen += 1;
        const prevLen = currLen;
        currLen = 0;
        // Each closure: depth-first over epsilon edges; true when it reaches the match state.
        for (let i = -1; i < prevLen; i++) {
          let pc: number;
          if (i < 0) {
            if (pos !== 0 && anchored) continue;
            pc = start;
          } else pc = next[i] ?? 0;
          let top = 0;
          epsStack[top++] = pc;
          while (top > 0) {
            const at = epsStack[--top] ?? 0;
            if (seen[at] === gen) continue;
            seen[at] = gen;
            const inst = ins[at];
            if (inst === undefined) continue;
            if (inst.kind === "match") return true;
            if (inst.kind === "split") {
              epsStack[top++] = inst.second;
              epsStack[top++] = inst.first;
            } else if (inst.kind === "save") {
              epsStack[top++] = inst.next;
            } else if (inst.kind === "assert") {
              if (inst.accepts(input, pos)) epsStack[top++] = inst.next;
            } else {
              curr[currLen++] = at;
            }
          }
        }
        if (pos >= len) return false;
        if (currLen === 0 && anchored) return false;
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
    } finally {
      this.#testGen = gen;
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
    if (this.groupCount === 0) {
      return { index: bestStart, groups: [input.slice(bestStart, bestEnd)] };
    }
    const caps = new Array<number>(this.#slots).fill(-1);
    caps[0] = bestStart;
    caps[1] = bestEnd;
    this.#dissect(this.#root, input, bestStart, bestEnd, caps, { steps: workSteps });
    const groups: Array<string | undefined> = [];
    for (let group = 0; group < caps.length; group += 2) {
      const begin = caps[group] ?? -1;
      const end = caps[group + 1] ?? -1;
      groups.push(begin < 0 || end < 0 ? undefined : input.slice(begin, end));
    }
    return { index: bestStart, groups };
  }

  #subNfa(node: Node): SubNfa {
    let nfa = this.#subNfaCache.get(node);
    if (nfa === undefined) {
      nfa = compileSubNfa(node);
      this.#subNfaCache.set(node, nfa);
    }
    return nfa;
  }

  /**
   * PostgreSQL/Spencer `cdissect`: splits the already-proven leftmost-longest match `[begin, end]`
   * top-down along the AST using forward/reverse Thompson NFA reachability (`O(M * S)` per split).
   */
  #dissect(
    node: Node,
    input: string,
    begin: number,
    end: number,
    caps: number[],
    budget: { steps: number },
  ): void {
    if (!nodeHasGroup(node)) return;
    switch (node.kind) {
      case "group": {
        for (let s = node.group * 2; s <= node.endGroup * 2 + 1; s++) caps[s] = -1;
        caps[node.group * 2] = begin;
        caps[node.group * 2 + 1] = end;
        this.#dissect(node.child, input, begin, end, caps, budget);
        return;
      }
      case "alternative": {
        for (const branch of node.children) {
          if (matchesSpan(this.#subNfa(branch), input, begin, end, budget)) {
            this.#dissect(branch, input, begin, end, caps, budget);
            return;
          }
        }
        return;
      }
      case "sequence": {
        const items = node.children;
        let cur = begin;
        for (let i = 0; i < items.length; i++) {
          const item = items[i];
          if (item === undefined) continue;
          if (i === items.length - 1) {
            this.#dissect(item, input, cur, end, caps, budget);
            return;
          }
          if (item.kind === "character") {
            const cp = input.codePointAt(cur) ?? 0;
            cur += cp > 0xffff ? 2 : 1;
            continue;
          }
          if (item.kind === "assert") continue;
          const restNode: Node =
            i + 1 === items.length - 1
              ? required(items[i + 1])
              : { kind: "sequence", children: items.slice(i + 1) };
          const leftEnds = forwardReachList(this.#subNfa(item), input, cur, end, budget);
          const rightStarts = backwardReach(this.#subNfa(restNode), input, cur, end, budget);
          let mid = -1;
          for (let k = leftEnds.length - 1; k >= 0; k--) {
            const candidate = leftEnds[k] ?? -1;
            if (candidate >= cur && rightStarts[candidate - cur] === 1) {
              mid = candidate;
              break;
            }
          }
          if (mid < cur) return;
          this.#dissect(item, input, cur, mid, caps, budget);
          cur = mid;
        }
        return;
      }
      case "repeat": {
        const { child, min, max } = node;
        if (min === 0) {
          if (begin === end) {
            if (max >= 1 && matchesSpan(this.#subNfa(child), input, begin, end, budget)) {
              this.#dissect(child, input, begin, end, caps, budget);
            }
            return;
          }
          if (max === 1) {
            this.#dissect(child, input, begin, end, caps, budget);
            return;
          }
          const childNfa = this.#subNfa(child);
          const childScratch = makeForwardScratch(childNfa.instructions.length);
          if (max === Infinity) {
            const canRest = backwardReach(this.#subNfa(node), input, begin, end, budget);
            const liveMask = backwardLiveMask(childNfa, input, begin, end, canRest, budget);
            let cur = begin;
            let lastStart = begin;
            let lastEnd = begin;
            while (cur < end) {
              const cEnds = forwardReachList(
                childNfa,
                input,
                cur,
                end,
                budget,
                childScratch,
                liveMask,
              );
              let mid = -1;
              for (let k = cEnds.length - 1; k >= 0; k--) {
                const candidate = cEnds[k] ?? -1;
                if (candidate > cur && canRest[candidate - begin] === 1) {
                  mid = candidate;
                  break;
                }
              }
              if (mid <= cur) break;
              lastStart = cur;
              lastEnd = mid;
              cur = mid;
            }
            if (lastEnd > lastStart) this.#dissect(child, input, lastStart, lastEnd, caps, budget);
            return;
          }
          const liveMask = backwardLiveMask(childNfa, input, begin, end, null, budget);
          let cur = begin;
          let count = 0;
          let lastStart = begin;
          let lastEnd = begin;
          while (cur < end && count < max) {
            const cEnds = forwardReachList(
              childNfa,
              input,
              cur,
              end,
              budget,
              childScratch,
              liveMask,
            );
            if (cEnds.length > 0 && cEnds[cEnds.length - 1] === end) {
              lastStart = cur;
              lastEnd = end;
              break;
            }
            const restNode: Node = { kind: "repeat", child, min: 0, max: max - count - 1 };
            const canRest = backwardReach(this.#subNfa(restNode), input, cur, end, budget);
            let mid = -1;
            for (let k = cEnds.length - 1; k >= 0; k--) {
              const candidate = cEnds[k] ?? -1;
              if (candidate > cur && candidate < end && canRest[candidate - cur] === 1) {
                mid = candidate;
                break;
              }
            }
            if (mid <= cur) break;
            lastStart = cur;
            lastEnd = mid;
            cur = mid;
            count += 1;
          }
          if (lastEnd > lastStart) this.#dissect(child, input, lastStart, lastEnd, caps, budget);
          return;
        }
        // min >= 1 (`+`, `{m,n}` with m >= 1): maximize iterations via prefix repeat(min-1, max-1) + final child.
        if (min === 1 && max === 1) {
          this.#dissect(child, input, begin, end, caps, budget);
          return;
        }
        const prefixNode: Node = {
          kind: "repeat",
          child,
          min: min - 1,
          max: max === Infinity ? Infinity : max - 1,
        };
        const prefixEnds = forwardReachList(this.#subNfa(prefixNode), input, begin, end, budget);
        const childStarts = backwardReach(this.#subNfa(child), input, begin, end, budget);
        let lastStart = -1;
        for (let k = prefixEnds.length - 1; k >= 0; k--) {
          const candidate = prefixEnds[k] ?? -1;
          if (candidate >= begin && childStarts[candidate - begin] === 1) {
            lastStart = candidate;
            break;
          }
        }
        if (lastStart >= begin) this.#dissect(child, input, lastStart, end, caps, budget);
        return;
      }
      default:
        return;
    }
  }

  exec(input: string, from = 0): RegexMatchResult | null {
    if (input.length > MAX_TEXT_OUTPUT_BYTES)
      limitExceeded("regular expression input exceeds scalar size limit");
    return this.#execUngrouped(input, from);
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
      if (!this.global) break;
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

/** A replacement's pieces: text to copy, or the number of a group. */
type Replacement = ReadonlyArray<Uint8Array | number>;
function parseReplacement(text: Uint8Array): Replacement {
  const pieces: Array<Uint8Array | number> = [];
  let copied: number[] = [];
  const flush = (): void => {
    if (copied.length > 0) pieces.push(Uint8Array.from(copied));
    copied = [];
  };
  for (let k = 0; k < text.length; k++) {
    const byte = text[k] ?? 0,
      next = text[k + 1];
    if (byte !== 92 || next === undefined) copied.push(byte);
    else {
      k++;
      if (next === 38 || (next >= 49 && next <= 57)) {
        flush();
        pieces.push(next === 38 ? 0 : next - 48);
      } else if (next === 92) copied.push(92);
      // PostgreSQL keeps the backslash of an unknown escape sequence (\0, \x).
      else copied.push(92, next);
    }
  }
  flush();
  return pieces;
}

/** One pass over a batch from the bytes of its values; a row the tables cannot answer is declined. */
abstract class RegexWriter implements JsonRowWriter {
  abstract readonly bound: number;
  readonly #text: TextColumn;
  constructor(
    text: Vector,
    readonly others: ReadonlyArray<Vector | undefined>,
    readonly regexOf: (row: number) => PosixRegex,
    readonly memory: TableMemory,
  ) {
    this.#text = new TextColumn(text);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const text = this.#text;
    if (!text.read(row)) return IS_NULL;
    for (const other of this.others)
      if (other !== undefined && !isValidSlot(other, row)) return IS_NULL;
    const regex = this.regexOf(row),
      matcher = regex.bytes(this.memory);
    if (matcher === null) return DECLINED;
    matcher.read(text.bytes, text.start, text.end);
    return this.put(regex, matcher, text, out, at);
  }
  protected abstract put(
    regex: PosixRegex,
    matcher: RegexBytes,
    text: TextColumn,
    out: Uint8Array,
    at: number,
  ): number;
}
class SubstringWriter extends RegexWriter {
  readonly bound: number;
  constructor(
    text: Vector,
    pattern: Vector,
    regexOf: (row: number) => PosixRegex,
    memory: TableMemory,
    rows: Uint16Array,
    count: number,
  ) {
    super(text, [pattern], regexOf, memory);
    this.bound = varlenBound(text, rows, count, 0);
  }
  protected put(
    regex: PosixRegex,
    matcher: RegexBytes,
    text: TextColumn,
    out: Uint8Array,
    at: number,
  ): number {
    const found = matcher.find(text.start);
    if (found === 0) return IS_NULL;
    if (found === GAVE_UP) return DECLINED;
    let group = 0;
    if (regex.groupCount > 0) {
      if (!matcher.groups()) return DECLINED;
      group = 2;
    }
    const from = matcher.at[group] ?? 0;
    return from < 0 ? IS_NULL : copyRun(text.bytes, from, matcher.at[group + 1] ?? 0, out, at);
  }
}
class ReplaceWriter extends RegexWriter {
  readonly bound: number;
  readonly #pieces: Replacement;
  readonly #groups: boolean;
  constructor(
    vectors: readonly [Vector, Vector, Vector, Vector | undefined],
    global: boolean,
    regexOf: (row: number) => PosixRegex,
    memory: TableMemory,
    rows: Uint16Array,
    count: number,
  ) {
    const [text, pattern, replacement, flags] = vectors;
    super(text, [pattern, flags], regexOf, memory);
    const constant = new TextColumn(replacement);
    constant.read(0);
    this.#pieces = parseReplacement(constant.bytes.subarray(constant.start, constant.end));
    let copied = 0,
      groups = 0;
    for (const piece of this.#pieces)
      if (typeof piece === "number") groups++;
      else copied += piece.length;
    this.#groups = this.#pieces.some((piece) => typeof piece === "number" && piece > 0);
    // Matches do not overlap: a group piece copies at most the value, and there is at most one
    // match for each character and one at the end.
    const total = varlenBound(text, rows, count, 0);
    this.bound = total * (1 + groups) + copied * (global ? total + count : count);
  }
  protected put(
    regex: PosixRegex,
    matcher: RegexBytes,
    text: TextColumn,
    out: Uint8Array,
    at: number,
  ): number {
    const { bytes, end } = text,
      found = matcher.at;
    let copied = text.start;
    for (let from = copied; ;) {
      const answer = matcher.find(from);
      if (answer === GAVE_UP) return DECLINED;
      if (answer === 0) break;
      if (this.#groups && !matcher.groups()) return DECLINED;
      const start = found[0] ?? 0,
        stop = found[1] ?? 0;
      at = copyRun(bytes, copied, start, out, at);
      for (const piece of this.#pieces) {
        if (typeof piece !== "number") at = copyRun(piece, 0, piece.length, out, at);
        else if (piece <= regex.groupCount && (found[2 * piece] ?? 0) >= 0)
          at = copyRun(bytes, found[2 * piece] ?? 0, found[2 * piece + 1] ?? 0, out, at);
      }
      copied = from = stop;
      if (!regex.global) break;
      if (stop === start) {
        if (stop === end) break;
        do from++;
        while (from < end && ((bytes[from] ?? 0) & 0xc0) === 0x80);
      }
    }
    return copyRun(bytes, copied, end, out, at);
  }
}

/** Compiles `regex_match`, `regexp_substr`, and `regexp_replace` scalar kernels. */
export function compileRegex(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  const memory: TableMemory = {
    take(bytes) {
      try {
        arena.take(bytes);
        return true;
      } catch (error) {
        if (error instanceof ExpressionMemoryError) return false;
        throw error;
      }
    },
    give: (bytes) => {
      arena.give(bytes);
    },
  };
  let cachedPattern: string | undefined;
  let cachedFlags: string | undefined;
  let cachedRegex: PosixRegex | undefined;
  const getRegex = (pattern: string, flags: string, allowGlobal: boolean): PosixRegex => {
    if (cachedRegex !== undefined && cachedPattern === pattern && cachedFlags === flags)
      return cachedRegex;
    const compiled = new PosixRegex(pattern, flags, allowGlobal);
    cachedRegex?.release();
    cachedPattern = pattern;
    cachedFlags = flags;
    cachedRegex = compiled;
    return compiled;
  };

  /** The expression of a row, whose pattern and flags are not NULL; read once if constant. */
  const regexReader = (
    pattern: Vector,
    flags: Vector | undefined,
    allowGlobal: boolean,
  ): ((row: number) => PosixRegex) => {
    const read = (row: number): PosixRegex =>
      getRegex(
        readText(pattern, row),
        flags === undefined ? "" : readText(flags, row),
        allowGlobal,
      );
    if (pattern.form !== "constant" || (flags !== undefined && flags.form !== "constant"))
      return read;
    let regex: PosixRegex | null = null;
    return (row) => (regex ??= read(row));
  };

  if (fn === "regex_match") {
    const [srcArg, patArg, flagArg] = args;
    if (srcArg === undefined || patArg === undefined || flagArg === undefined)
      throw new TypeError("regex_match expects 3 arguments");
    const out = arena.flat({ kind: "bool" });
    // Answers by dictionary entry for a constant pattern and flags (UNKNOWN until a row needs
    // one, so an entry no row reaches is never matched).
    let dictId = -1;
    let dictVec: FlatVector | null = null;
    let dictRegex: PosixRegex | null = null;
    let dictResults: Uint8Array | null = null;
    const matches = (regex: PosixRegex, vector: Vector, text: TextColumn, row: number): number => {
      const matcher = regex.bytes(memory);
      if (matcher !== null && text.read(row)) {
        matcher.read(text.bytes, text.start, text.end);
        const answer = matcher.test();
        if (answer !== GAVE_UP) return answer;
      }
      return regex.test(readText(vector, row)) ? 1 : 0;
    };
    return {
      type: { kind: "bool" },
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const s = srcArg.evaluate(batch, rows);
        const p = patArg.evaluate(batch, rows);
        const f = flagArg.evaluate(batch, rows);
        const values = (out.vector.data as { values: Uint8Array }).values;
        let nulls = false;
        const text = new TextColumn(s);
        const count = countIn(rows, batch.length);
        const idx = rowsIn(rows);
        if (p.form === "constant" && f.form === "constant") {
          // One pattern for the batch: decoded and compiled (or cache-checked) once.
          if (!isValidSlot(p, 0) || !isValidSlot(f, 0)) {
            for (let k = 0; k < count; k++) setValidity(out.validity, idx[k] ?? 0, false);
            out.vector.length = batch.length;
            out.vector.validity = out.validity;
            return out.vector;
          }
          let regex: PosixRegex | null = null;
          const pattern = (): PosixRegex =>
            (regex ??= getRegex(readText(p, 0), readText(f, 0), false));
          if (s.form === "dictionary") {
            const dict = s.dictionary;
            const dVal = dict.validity;
            // The answers this batch reads, made current at its first non-NULL row: the
            // pattern compiles (and may fail) only when a row needs it, as row by row.
            let results: Uint8Array | null = null;
            for (let k = 0; k < count; k++) {
              const row = idx[k] ?? 0;
              if (!isValidSlot(s, row)) {
                setValidity(out.validity, row, false);
                nulls = true;
                continue;
              }
              const code = s.codes[row] ?? 0;
              if (dVal !== null && ((dVal[code >>> 5] ?? 0) & (1 << (code & 31))) === 0) {
                setValidity(out.validity, row, false);
                nulls = true;
                continue;
              }
              if (results === null) {
                const compiled = pattern();
                if (
                  dictId !== s.dictionaryId ||
                  dictVec !== dict ||
                  dictRegex !== compiled ||
                  dictResults === null
                ) {
                  dictId = s.dictionaryId;
                  dictVec = dict;
                  dictRegex = compiled;
                  dictResults = new Uint8Array(dict.length).fill(UNKNOWN);
                } else if (dictResults.length < dict.length) {
                  const grown = new Uint8Array(dict.length).fill(UNKNOWN);
                  grown.set(dictResults);
                  dictResults = grown;
                }
                results = dictResults;
              }
              let r = results[code] ?? UNKNOWN;
              if (r === UNKNOWN) {
                r = matches(pattern(), s, text, row);
                results[code] = r;
              }
              values[row] = r;
              setValidity(out.validity, row, true);
            }
          } else {
            for (let k = 0; k < count; k++) {
              const row = idx[k] ?? 0;
              if (!isValidSlot(s, row)) {
                setValidity(out.validity, row, false);
                nulls = true;
                continue;
              }
              values[row] = matches(pattern(), s, text, row);
              setValidity(out.validity, row, true);
            }
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }
        for (let k = 0; k < count; k++) {
          const row = idx[k] ?? 0;
          if (!isValidSlot(s, row) || !isValidSlot(p, row) || !isValidSlot(f, row)) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          const regex = getRegex(readText(p, row), readText(f, row), false);
          values[row] = matches(regex, s, text, row);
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
        const regexOf = regexReader(p, undefined, false);
        const compute = (row: number): string | null => {
          if (!isValidSlot(s, row) || !isValidSlot(p, row)) return null;
          const regex = regexOf(row);
          const found = regex.exec(readText(s, row));
          if (found === null) return null;
          // PostgreSQL SUBSTRING(text FROM pattern): returns group 1 if present, else full match.
          const selected = regex.groupCount > 0 ? found.groups[1] : found.groups[0];
          return selected ?? null;
        };
        const ascending = ascendingSelection(rows),
          count = countIn(ascending, batch.length);
        const writer = new SubstringWriter(s, p, regexOf, memory, rowsIn(ascending), count);
        return (
          out.write(batch.length, ascending, writer, compute) ??
          out.build(batch.length, rows, "regexp_substr", compute)
        );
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
        const regexOf = regexReader(p, f, true);
        const compute = (row: number): string | null => {
          if (
            !isValidSlot(s, row) ||
            !isValidSlot(p, row) ||
            !isValidSlot(r, row) ||
            (f !== undefined && !isValidSlot(f, row))
          )
            return null;
          return regexOf(row).replace(readText(s, row), readText(r, row));
        };
        // Only a constant replacement and constant flags bound the result before it is computed.
        if (
          r.form === "constant" &&
          isValidSlot(r, 0) &&
          (f === undefined || (f.form === "constant" && isValidSlot(f, 0)))
        ) {
          const ascending = ascendingSelection(rows);
          const writer = new ReplaceWriter(
            [s, p, r, f],
            f !== undefined && readText(f, 0).includes("g"),
            regexOf,
            memory,
            rowsIn(ascending),
            countIn(ascending, batch.length),
          );
          const written = out.write(batch.length, ascending, writer, compute);
          if (written !== null) return written;
        }
        return out.build(batch.length, rows, "regexp_replace", compute);
      },
    };
  }

  throw new TypeError(`Unknown regex kernel: ${fn}`);
}
