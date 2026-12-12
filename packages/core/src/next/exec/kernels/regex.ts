/**
 * Self-contained POSIX regular expression and SIMILAR TO scalar kernels for 1.0 execution.
 *
 * Implements PostgreSQL's leftmost-longest POSIX alternation, POSIX character classes, capture
 * groups, bounded NFA work/state ceilings (no host RegExp backtracking on SQL input), and
 * governor-charged `VarlenTextOut` outputs with SQLSTATE 2201B / 22023 / 22025 / 54000 errors.
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector, VectorData } from "../../vector/vector.js";
import { ExecutionError } from "../errors.js";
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
const MAX_PATTERN_MATCH_STEPS = 1_000_000;
const MAX_STATES = 65_536;
const UTF8_DECODER = new TextDecoder();

type VarlenData = Extract<VectorData, { layout: "varlen" }>;

function readText(vector: Vector, row: number): string {
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data as VarlenData;
  const bytes = data.bytes.subarray(data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
  return bytes.length === 0 ? "" : UTF8_DECODER.decode(bytes);
}

type Node =
  | { readonly kind: "character"; readonly matches: (value: string) => boolean }
  | { readonly kind: "assert"; readonly accepts: (input: string, position: number) => boolean }
  | { readonly kind: "sequence"; readonly children: readonly Node[] }
  | { readonly kind: "alternative"; readonly children: readonly Node[] }
  | { readonly kind: "group"; readonly child: Node; readonly group: number }
  | { readonly kind: "repeat"; readonly child: Node; readonly min: number; readonly max: number };

type Instruction =
  | {
      readonly kind: "character";
      readonly matches: (value: string) => boolean;
      readonly next: number;
    }
  | {
      readonly kind: "assert";
      readonly accepts: (input: string, position: number) => boolean;
      readonly next: number;
    }
  | { readonly kind: "save"; readonly slot: number; readonly next: number }
  | { kind: "split"; first: number; readonly second: number }
  | { readonly kind: "match" };

function required<T>(value: T | undefined): T {
  if (value === undefined)
    throw new ExecutionError("Invalid regular expression program", "MINNOW_REGEX_INVALID", "2201B");
  return value;
}

const POSIX_CLASSES: Readonly<Record<string, string>> = {
  alnum: "A-Za-z0-9",
  alpha: "A-Za-z",
  blank: " \\t",
  cntrl: "\\x00-\\x1f\\x7f",
  digit: "0-9",
  graph: "\\x21-\\x7e",
  lower: "a-z",
  print: "\\x20-\\x7e",
  punct: "!-/:-@\\[-`{-~",
  space: "\\s",
  upper: "A-Z",
  word: "A-Za-z0-9_",
  xdigit: "A-Fa-f0-9",
};

const VALID_FLAGS = new Set(["g", "i", "c", "n", "m", "p", "w"]);

function invalidRegex(reason: string): never {
  throw new ExecutionError(
    `invalid regular expression: ${reason}`,
    "MINNOW_REGEX_INVALID",
    "2201B",
  );
}

function limitExceeded(reason: string): never {
  throw new ExecutionError(reason, "MINNOW_REGEX_LIMIT", "54000");
}

/** POSIX leftmost-longest preference: longer whole match wins, then earlier group starts / longer groups. */
function preferredCaptures(candidate: readonly number[], current: readonly number[]): boolean {
  const candEnd = candidate[1] ?? -1;
  const curEnd = current[1] ?? -1;
  if (candEnd !== curEnd) return candEnd > curEnd;
  for (let i = 2; i < candidate.length; i += 2) {
    const cs = candidate[i] ?? -1;
    const ce = candidate[i + 1] ?? -1;
    const os = current[i] ?? -1;
    const oe = current[i + 1] ?? -1;
    if (cs !== os) {
      if (cs < 0) return false;
      if (os < 0) return true;
      return cs < os;
    }
    if (ce !== oe) return ce > oe;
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

export interface RegexMatchResult {
  readonly index: number;
  readonly groups: ReadonlyArray<string | undefined>;
}

/** Bounded POSIX ERE NFA VM with leftmost-longest alternation and capture groups. */
export class PosixRegex {
  readonly #instructions: Instruction[] = [{ kind: "match" }];
  readonly #start: number;
  readonly #slots: number;
  readonly #global: boolean;
  readonly groupCount: number;

  constructor(pattern: string, flags: string, allowGlobal = true) {
    if (pattern.length > MAX_PATTERN_CHARS)
      limitExceeded(`regular expression exceeds ${String(MAX_PATTERN_CHARS)} characters`);
    validateFlags(flags, allowGlobal);
    this.#global = flags.includes("g");
    const insensitive = flags.lastIndexOf("i") > flags.lastIndexOf("c");
    const newlineDot = flags.includes("n") || flags.includes("m") || flags.includes("p");
    const newlineAnchor = flags.includes("n") || flags.includes("m") || flags.includes("w");
    let cursor = 0;
    let groups = 0;

    const character = (source: string): Node => {
      let expression: RegExp;
      try {
        expression = new RegExp(`^(?:${source})$`, insensitive ? "iu" : "u");
      } catch {
        invalidRegex("invalid character or class");
      }
      return { kind: "character", matches: (value) => expression.test(value) };
    };

    const sequence = (depth: number): Node => {
      const children: Node[] = [];
      while (cursor < pattern.length && pattern[cursor] !== ")" && pattern[cursor] !== "|") {
        const current = pattern[cursor++];
        let node: Node;
        if (current === "(") {
          if (depth >= MAX_NESTING_DEPTH)
            limitExceeded("regular expression nesting limit exceeded");
          let capturing = true;
          if (pattern[cursor] === "?") {
            if (pattern.slice(cursor, cursor + 2) !== "?:")
              invalidRegex("lookaround and inline flags are unsupported");
            cursor += 2;
            capturing = false;
          }
          const group = capturing ? ++groups : 0;
          if (groups > 32) limitExceeded("regular expression capture limit is 32");
          const child = alternative(depth + 1);
          if (pattern[cursor++] !== ")") invalidRegex("parentheses () not balanced");
          node = capturing ? { kind: "group", child, group } : child;
        } else if (current === "[") {
          let source = "[";
          if (pattern[cursor] === "^") {
            source += "^";
            cursor += 1;
          }
          if (pattern[cursor] === "]") {
            source += "\\]";
            cursor += 1;
          }
          while (cursor < pattern.length && pattern[cursor] !== "]") {
            if (pattern.slice(cursor, cursor + 2) === "[:") {
              const end = pattern.indexOf(":]", cursor + 2);
              const name = end < 0 ? "" : pattern.slice(cursor + 2, end);
              const expanded = POSIX_CLASSES[name];
              if (expanded === undefined) invalidRegex("invalid character class");
              source += expanded;
              cursor = end + 2;
            } else {
              const member = pattern[cursor++];
              if (member === "\\") {
                const escaped = pattern[cursor++];
                if (escaped === undefined) invalidRegex("invalid escape (\\) sequence");
                source += `\\${escaped}`;
              } else {
                source += required(member);
              }
            }
          }
          if (pattern[cursor++] !== "]") invalidRegex("brackets [] not balanced");
          if (source === "[" || source === "[^") invalidRegex("empty character class");
          const predicate = character(`${source}]`);
          node =
            newlineDot && source.startsWith("[^") && predicate.kind === "character"
              ? {
                  kind: "character",
                  matches: (value) => value !== "\n" && predicate.matches(value),
                }
              : predicate;
        } else if (current === "^") {
          node = {
            kind: "assert",
            accepts: (input, position) =>
              position === 0 || (newlineAnchor && input[position - 1] === "\n"),
          };
        } else if (current === "$") {
          node = {
            kind: "assert",
            accepts: (input, position) =>
              position === input.length || (newlineAnchor && input[position] === "\n"),
          };
        } else if (current === ".") {
          node = { kind: "character", matches: (value) => !newlineDot || value !== "\n" };
        } else if (current === "\\") {
          const escaped = pattern[cursor++];
          if (escaped === undefined) invalidRegex("trailing backslash (\\)");
          if (escaped >= "0" && escaped <= "9")
            invalidRegex("pattern backreferences are unsupported");
          if ("dDsSwW".includes(escaped)) node = character(`\\${escaped}`);
          else if ("nrtfv".includes(escaped)) node = character(`\\${escaped}`);
          else if (/[A-Za-z]/u.test(escaped)) invalidRegex(`invalid escape \\${escaped}`);
          else node = character(`\\${escaped}`);
        } else {
          if (current === "*" || current === "+" || current === "?" || current === "{")
            invalidRegex("quantifier operand invalid");
          const point = pattern.codePointAt(cursor - 1);
          const literal = point === undefined ? "" : String.fromCodePoint(point);
          cursor += literal.length - 1;
          node = character(literal.replace(/[\\^$.*+?()[\]{}|]/gu, "\\$&"));
        }
        const quantifier = pattern[cursor];
        if (quantifier === "*" || quantifier === "+" || quantifier === "?") {
          cursor += 1;
          node = {
            kind: "repeat",
            child: node,
            min: quantifier === "+" ? 1 : 0,
            max: quantifier === "?" ? 1 : Infinity,
          };
        } else if (quantifier === "{") {
          const match = /^\{(\d+)(?:,(\d*))?\}/u.exec(pattern.slice(cursor));
          if (match === null) invalidRegex("invalid repetition count(s)");
          const min = Number(match[1]);
          const max = match[2] === undefined ? min : match[2] === "" ? Infinity : Number(match[2]);
          if (min > 1000 || (max !== Infinity && max > 1000))
            limitExceeded("regular expression repetition limit is 1000");
          if (min > max) invalidRegex("invalid repetition count(s)");
          cursor += match[0].length;
          node = { kind: "repeat", child: node, min, max };
        }
        const nextQuant = pattern[cursor] ?? "";
        if (nextQuant === "*" || nextQuant === "+" || nextQuant === "?" || nextQuant === "{")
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

    const root = alternative(0);
    if (cursor !== pattern.length) invalidRegex("parentheses () not balanced");
    this.groupCount = groups;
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

  #spend(work: { remaining: number }): void {
    if (--work.remaining < 0) limitExceeded("SQL pattern match exceeds its work limit");
  }

  #search(
    input: string,
    from: number,
    capture: boolean,
    work: { remaining: number },
  ): RegexMatchResult | boolean | null {
    if (input.length > MAX_TEXT_OUTPUT_BYTES)
      limitExceeded("regular expression input exceeds scalar size limit");
    const visited = new Map<string | number, number>();
    for (let start = from; start <= input.length;) {
      if (capture) visited.clear();
      const stack: Array<{ pc: number; position: number; captures: number[] | null }> = [
        {
          pc: this.#start,
          position: start,
          captures: capture ? new Array<number>(this.#slots).fill(-1) : null,
        },
      ];
      let best: number[] | undefined;
      while (stack.length > 0) {
        const state = required(stack.pop());
        let { pc, position } = state;
        const captures = state.captures;
        for (;;) {
          this.#spend(work);
          const key =
            captures === null
              ? position * MAX_STATES + pc
              : `${String(pc)}:${String(position)}:${captures.join(",")}`;
          if (visited.has(key)) break;
          if (visited.size >= MAX_STATES) {
            for (const [previous, owner] of visited) if (owner < start) visited.delete(previous);
          }
          if (visited.size >= MAX_STATES)
            limitExceeded("regular expression match state limit exceeded");
          visited.set(key, start);
          const instruction = required(this.#instructions[pc]);
          if (instruction.kind === "match") {
            if (captures === null) return true;
            captures[0] = start;
            captures[1] = position;
            if (best === undefined || preferredCaptures(captures, best)) best = captures;
            break;
          }
          if (instruction.kind === "split") {
            if (stack.length >= MAX_STATES)
              limitExceeded("regular expression branch limit exceeded");
            stack.push({
              pc: instruction.second,
              position,
              captures: captures === null ? null : captures.slice(),
            });
            pc = instruction.first;
          } else if (instruction.kind === "save") {
            if (captures !== null) captures[instruction.slot] = position;
            pc = instruction.next;
          } else if (instruction.kind === "assert") {
            if (!instruction.accepts(input, position)) break;
            pc = instruction.next;
          } else {
            const point = input.codePointAt(position);
            if (point === undefined) break;
            const character = String.fromCodePoint(point);
            if (!instruction.matches(character)) break;
            position += character.length;
            pc = instruction.next;
          }
        }
      }
      if (best !== undefined) {
        const groups: Array<string | undefined> = [];
        for (let group = 0; group < best.length; group += 2) {
          const begin = best[group] ?? -1;
          const end = best[group + 1] ?? -1;
          groups.push(begin < 0 || end < 0 ? undefined : input.slice(begin, end));
        }
        return { index: start, groups };
      }
      if (start === input.length) break;
      const point = input.codePointAt(start);
      start += point !== undefined && point > 0xffff ? 2 : 1;
    }
    return capture ? null : false;
  }

  test(input: string): boolean {
    return this.#search(input, 0, false, { remaining: MAX_PATTERN_MATCH_STEPS }) === true;
  }

  exec(input: string): RegexMatchResult | null {
    const res = this.#search(input, 0, true, { remaining: MAX_PATTERN_MATCH_STEPS });
    return typeof res === "boolean" ? null : res;
  }

  replace(input: string, replacement: string): string {
    const work = { remaining: MAX_PATTERN_MATCH_STEPS };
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
            out += next;
          }
        } else {
          out += ch;
        }
      }
      return out;
    };
    for (;;) {
      const found = this.#search(input, from, true, work);
      if (found === null || typeof found === "boolean") break;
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

/** Translates a PostgreSQL SIMILAR TO pattern into an anchored POSIX regular expression. */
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
      if (i >= pattern.length)
        throw new ExecutionError(
          "SIMILAR TO pattern must not end with escape character",
          "MINNOW_INVALID_ESCAPE",
          "22025",
        );
      const cp = pattern.codePointAt(i);
      const lit = cp === undefined ? "" : String.fromCodePoint(cp);
      i += lit.length;
      out += /[\\^$.*+?()[\]{}|-]/u.test(lit) ? `\\${lit}` : lit;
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
      out += ch;
      i += 1;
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
    if (ch === "%") {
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
