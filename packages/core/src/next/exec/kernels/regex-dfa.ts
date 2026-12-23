/**
 * A regular expression over UTF-8 bytes, as automata built while they run: a state is a set of
 * places in the NFA, and each (state, character class) step is computed once and then read from a
 * table. `regex.ts` parses patterns and its NFA defines what they match; this finds the same
 * leftmost-longest match and the same groups, or gives up, and then the NFA answers.
 *
 * It gives up when the tables reach their limit or the memory pool refuses them, and when one
 * value takes many times its own length in steps. The tables are bounded by the limit, whatever
 * the data holds, and are charged as they grow.
 */
import type { CharPredicate, Instruction, Node } from "./regex.js";

/** No answer: the NFA must give it. */
export const GAVE_UP = -2;
const NONE = -1;
const MAX_INSTRUCTIONS = 1024;
const MAX_PREDICATES = 256;
const MAX_CLASSES = 128;
const MAX_TABLE_BYTES = 256 * 1024;
const MAX_ENDS = 16_384;
/** The state nothing can match from. State 0 is not used: its table entry means "not known". */
const DEAD = 1;

/** Where the tables' memory comes from; `take` answers false when it is refused. */
export interface TableMemory {
  take(bytes: number): boolean;
  give(bytes: number): void;
}
export interface Program {
  readonly instructions: readonly Instruction[];
  readonly start: number;
}
export interface RegexParts {
  readonly root: Node;
  readonly groupCount: number;
  /** The pattern can only match at the start of the text. */
  readonly anchored: boolean;
  /** The program of a node, without groups. */
  readonly compile: (node: Node) => Program;
  readonly isWord: CharPredicate;
}

/** What an assertion can see of a character beside it: none, a newline, a word character, other. */
const NEIGHBOURS = ["", "\n", "a", "-"] as const;

/**
 * The classes of characters no predicate of the pattern can tell apart. Class 0 is the end of the
 * text. Classes are found as characters are met.
 */
class CharacterClasses {
  readonly ascii = new Uint8Array(128);
  /** A character of each class, and what an assertion sees of it. */
  readonly samples: number[] = [-1];
  readonly kinds: number[] = [0];
  readonly #known = new Map<string, number>();
  readonly #predicates: readonly CharPredicate[];
  /** Classes of non-ASCII characters met lately, by the low bits of the character. */
  readonly #recent = new Int32Array(256);
  readonly #recentClass = new Uint8Array(256);
  constructor(
    predicates: Iterable<CharPredicate>,
    readonly isWord: CharPredicate,
  ) {
    this.#predicates = [...predicates];
    for (let cp = 0; cp < 128; cp++) this.ascii[cp] = this.#classify(cp);
  }
  kindOf(cp: number): number {
    return cp === 10 ? 1 : this.isWord(cp) ? 2 : 3;
  }
  #classify(cp: number): number {
    const kind = this.kindOf(cp);
    let key = String(kind);
    for (const matches of this.#predicates) key += matches(cp) ? "1" : "0";
    let id = this.#known.get(key);
    if (id === undefined) {
      id = this.samples.length;
      if (id >= MAX_CLASSES) return 0;
      this.#known.set(key, id);
      this.samples.push(cp);
      this.kinds.push(kind);
    }
    return id;
  }
  /** The class of a non-ASCII character, or 0 when there are too many. */
  wide(cp: number): number {
    const slot = cp & 255;
    if (this.#recent[slot] !== cp) {
      this.#recent[slot] = cp;
      this.#recentClass[slot] = this.#classify(cp);
    }
    return this.#recentClass[slot] ?? 0;
  }
}

/** Bytes of the character `lead` starts. */
const widthOf = (lead: number): number => (lead < 128 ? 1 : lead < 0xe0 ? 2 : lead < 0xf0 ? 3 : 4);
function characterAt(bytes: Uint8Array, at: number): number {
  const lead = bytes[at] ?? 0;
  if (lead < 128) return lead;
  const second = (bytes[at + 1] ?? 0) & 63;
  if (lead < 0xe0) return ((lead & 31) << 6) | second;
  const third = (bytes[at + 2] ?? 0) & 63;
  if (lead < 0xf0) return ((lead & 15) << 12) | (second << 6) | third;
  return ((lead & 7) << 18) | (second << 12) | (third << 6) | ((bytes[at + 3] ?? 0) & 63);
}

/** What the automata of one pattern share: the text, its classes, memory and steps. */
class Shared {
  bytes: Uint8Array = new Uint8Array(0);
  start = 0;
  end = 0;
  /** Steps left for this value. */
  steps = 0;
  /** Set once the tables may not grow; the pattern stays with the NFA from then on. */
  full = false;
  charged = 0;
  readonly classes: CharacterClasses;
  constructor(
    classes: CharacterClasses,
    readonly memory: TableMemory,
  ) {
    this.classes = classes;
  }
  charge(bytes: number): boolean {
    if (this.full || this.charged + bytes > MAX_TABLE_BYTES || !this.memory.take(bytes)) {
      this.full = true;
      return false;
    }
    this.charged += bytes;
    return true;
  }
  /** For a pattern the tables cannot hold. */
  giveUp(): typeof GAVE_UP {
    this.full = true;
    return GAVE_UP;
  }
  release(bytes: number): void {
    this.charged -= bytes;
    this.memory.give(bytes);
  }
  /** The class of the character at `at`, or 0 at the end of the text. */
  classAt(at: number): number {
    if (at >= this.end) return 0;
    const cp = characterAt(this.bytes, at);
    return cp < 128 ? (this.classes.ascii[cp] ?? 0) : this.classes.wide(cp);
  }
  kindBefore(at: number): number {
    if (at <= this.start) return 0;
    do at--;
    while (((this.bytes[at] ?? 0) & 0xc0) === 0x80);
    return this.classes.kindOf(characterAt(this.bytes, at));
  }
}

/** One program's automaton. A step reads the class ahead, so an assertion can see both sides. */
class Automaton {
  /** For each state and class: the next state's row, doubled, plus 1 if a match ends before it. */
  #table: Int32Array;
  #stride = 16;
  #places: Array<readonly number[]> = [[], []];
  #kinds: number[] = [0, 0];
  #charged = 0;
  readonly #ids = new Map<string, number>();
  /** The first state after each kind of neighbour, once made. */
  readonly #first = [0, 0, 0, 0];
  readonly #asserts: boolean;
  readonly #program: Program;
  readonly #shared: Shared;
  readonly #searches: boolean;
  /** `searches` starts the pattern again at every character. */
  constructor(program: Program, shared: Shared, searches: boolean) {
    this.#program = program;
    this.#shared = shared;
    this.#searches = searches;
    this.#asserts = program.instructions.some(({ kind }) => kind === "assert");
    this.#table = new Int32Array(0);
    if (program.instructions.length > MAX_INSTRUCTIONS) shared.full = true;
  }
  #charge(bytes: number): boolean {
    if (!this.#shared.charge(bytes)) return false;
    this.#charged += bytes;
    return true;
  }
  /** The row of the state with these places, or 0 when the tables are full. */
  #state(places: number[], kind: number): number {
    if (places.length === 0) return DEAD * this.#stride;
    places.sort((a, b) => a - b);
    const key = `${String(kind)}:${places.join()}`;
    let id = this.#ids.get(key);
    if (id === undefined) {
      id = this.#places.length;
      const need = (id + 1) * this.#stride;
      if (!this.#charge(96 + 12 * places.length)) return 0;
      if (this.#table.length < need) {
        const size = Math.max(need, 4 * this.#stride, 2 * this.#table.length);
        if (!this.#charge(4 * (size - this.#table.length))) return 0;
        const grown = new Int32Array(size);
        grown.set(this.#table);
        // Nothing leaves the dead state.
        if (this.#table.length === 0)
          grown.fill(DEAD * this.#stride * 2, this.#stride, 2 * this.#stride);
        this.#table = grown;
      }
      this.#ids.set(key, id);
      this.#places.push(places);
      this.#kinds.push(kind);
    }
    return id * this.#stride;
  }
  /** Forgets every state, for rows wide enough for the classes met since. */
  #widen(): void {
    while (this.#stride < this.#shared.classes.samples.length) this.#stride *= 2;
    this.#shared.release(this.#charged);
    this.#charged = 0;
    this.#table = new Int32Array(0);
    this.#places = [[], []];
    this.#kinds = [0, 0];
    this.#ids.clear();
    this.#first.fill(0);
  }
  /** Where a run after a neighbour of `kind` starts; 0 when the tables are full. */
  first(at: number): number {
    if (this.#shared.classes.samples.length > this.#stride) this.#widen();
    const kind = this.#asserts ? this.#shared.kindBefore(at) : 0;
    let row = this.#first[kind] ?? 0;
    if (row === 0) {
      row = this.#state([this.#program.start], kind);
      this.#first[kind] = row;
    }
    return row;
  }
  /** Computes one table entry; 0 when there is no room for its state. */
  #step(row: number, next: number): number {
    const { classes } = this.#shared,
      state = row / this.#stride,
      { instructions, start } = this.#program;
    const beside = [
      NEIGHBOURS[this.#kinds[state] ?? 0] ?? "",
      NEIGHBOURS[classes.kinds[next] ?? 0] ?? "",
    ] as const;
    const around = beside[0] + beside[1],
      sample = classes.samples[next] ?? -1;
    const stack = [...(this.#places[state] ?? [])],
      seen = new Set<number>(),
      onward = new Set<number>();
    let matched = 0;
    for (let at = stack.pop(); at !== undefined; at = stack.pop()) {
      if (seen.has(at)) continue;
      seen.add(at);
      const instruction = instructions[at];
      switch (instruction?.kind) {
        case "match":
          matched = 1;
          break;
        case "split":
          stack.push(instruction.first, instruction.second);
          break;
        case "save":
          stack.push(instruction.next);
          break;
        case "assert":
          if (instruction.accepts(around, beside[0].length)) stack.push(instruction.next);
          break;
        case "character":
          if (sample >= 0 && instruction.matches(sample)) onward.add(instruction.next);
      }
    }
    if (this.#searches && next !== 0) onward.add(start);
    const target = this.#state([...onward], this.#asserts ? (classes.kinds[next] ?? 0) : 0);
    if (target === 0) return 0;
    const entry = 2 * target + matched;
    this.#table[row + next] = entry;
    return entry;
  }
  /**
   * The end of the longest match from `from` that ends by `stop`, NONE or GAVE_UP. With `ends`,
   * all its ends, shortest first, and their number instead.
   */
  longest(from: number, stop: number, ends?: Int32Array): number {
    let row = this.first(from);
    const shared = this.#shared;
    if (row === 0) return GAVE_UP;
    const { bytes, classes } = shared,
      { ascii } = classes,
      stride = this.#stride,
      dead = DEAD * stride;
    let table = this.#table,
      last = NONE,
      count = 0,
      at = from;
    for (;;) {
      let next: number,
        width = 1;
      if (at < stop) {
        const byte = bytes[at] ?? 0;
        if (byte < 128) next = ascii[byte] ?? 0;
        else {
          next = classes.wide(characterAt(bytes, at));
          width = widthOf(byte);
          if (next === 0) return shared.giveUp();
          if (next >= stride) return this.longest(from, stop, ends);
        }
      } else {
        next = shared.classAt(stop);
        if (next === 0 && stop < shared.end) return shared.giveUp();
        if (next >= stride) return this.longest(from, stop, ends);
      }
      let entry = table[row + next] ?? 0;
      if (entry === 0) {
        entry = this.#step(row, next);
        if (entry === 0) return GAVE_UP;
        table = this.#table;
      }
      if ((entry & 1) === 1) {
        last = at;
        if (ends !== undefined) {
          if (count === ends.length) return GAVE_UP;
          ends[count++] = at;
        }
      }
      row = entry >> 1;
      if (row === dead || at >= stop) break;
      at += width;
    }
    shared.steps -= at - from + 1;
    return ends === undefined ? last : count;
  }
  /** 1 if there is a match anywhere from `from`, 0 if there is none, or GAVE_UP. */
  search(from: number): number {
    let row = this.first(from);
    const shared = this.#shared;
    if (row === 0) return GAVE_UP;
    const { bytes, end, classes } = shared,
      { ascii } = classes,
      stride = this.#stride,
      dead = DEAD * stride;
    let table = this.#table;
    for (let at = from; ;) {
      let next = 0,
        width = 1;
      if (at < end) {
        const byte = bytes[at] ?? 0;
        if (byte < 128) next = ascii[byte] ?? 0;
        else {
          next = classes.wide(characterAt(bytes, at));
          width = widthOf(byte);
          if (next === 0) return shared.giveUp();
          if (next >= stride) return this.search(from);
        }
      }
      let entry = table[row + next] ?? 0;
      if (entry === 0) {
        entry = this.#step(row, next);
        if (entry === 0) return GAVE_UP;
        table = this.#table;
      }
      if ((entry & 1) === 1) return 1;
      row = entry >> 1;
      if (row === dead || at >= end) return 0;
      at += width;
    }
  }
  /** The first place from `from` where a match may start, by the characters around it alone. */
  candidate(from: number): number {
    let row = this.first(from);
    const { bytes, end, classes } = this.#shared,
      { ascii, kinds } = classes,
      table = this.#table,
      first = this.#first,
      nothing = DEAD * this.#stride * 2;
    let at = from;
    for (; at < end; at++) {
      const byte = bytes[at] ?? 0,
        next = ascii[byte] ?? 0;
      if (byte >= 128 || row === 0 || table[row + next] !== nothing) break;
      if (this.#asserts) row = first[kinds[next] ?? 0] ?? 0;
    }
    return at;
  }
}

function predicatesOf(node: Node, into: Set<CharPredicate>): void {
  switch (node.kind) {
    case "character":
      into.add(node.matches);
      break;
    case "assert":
      break;
    case "group":
    case "repeat":
      predicatesOf(node.child, into);
      break;
    case "sequence":
    case "alternative":
      for (const child of node.children) predicatesOf(child, into);
  }
}
function hasGroup(node: Node): boolean {
  switch (node.kind) {
    case "character":
    case "assert":
      return false;
    case "group":
      return true;
    case "repeat":
      return hasGroup(node.child);
    case "sequence":
    case "alternative":
      return node.children.some(hasGroup);
  }
}

/** A pattern over the bytes of one value at a time. */
export class RegexBytes {
  /** After `find`, where the match is; after `groups`, where each group is, or −1. */
  readonly at: Int32Array;
  readonly #shared: Shared;
  readonly #parts: RegexParts;
  readonly #whole: Automaton;
  #search: Automaton | null = null;
  readonly #nodes = new Map<Node, Automaton>();
  /** The nodes a sequence or a repetition leaves after its first members. */
  readonly #rests = new Map<Node, Array<Node | undefined>>();
  readonly #grouped = new Map<Node, boolean>();
  #ends = new Int32Array(0);
  constructor(parts: RegexParts, memory: TableMemory) {
    this.#parts = parts;
    this.at = new Int32Array(2 * (parts.groupCount + 1));
    const predicates = new Set<CharPredicate>();
    predicatesOf(parts.root, predicates);
    const many = predicates.size > MAX_PREDICATES;
    this.#shared = new Shared(new CharacterClasses(many ? [] : predicates, parts.isWord), memory);
    this.#whole = new Automaton(parts.compile(parts.root), this.#shared, false);
    if (many) this.#shared.full = true;
  }
  /** False once the NFA must answer for every value. */
  get usable(): boolean {
    return !this.#shared.full;
  }
  /** Gives back the memory of a pattern no longer used. */
  release(): void {
    this.#shared.release(this.#shared.charged);
    this.#shared.full = true;
  }
  /** Sets the text that the other methods read. */
  read(bytes: Uint8Array, start: number, end: number): void {
    const shared = this.#shared;
    shared.bytes = bytes;
    shared.start = start;
    shared.end = end;
    shared.steps = 1024 + 16 * (end - start);
  }
  /** 1 if the text has a match, 0 if not, or GAVE_UP. */
  test(from = this.#shared.start): number {
    this.#search ??= new Automaton(
      this.#parts.compile(this.#parts.root),
      this.#shared,
      !this.#parts.anchored,
    );
    return this.#shared.full ? GAVE_UP : this.#search.search(from);
  }
  /** 1 with the leftmost, then longest match from `from` in `at`, 0 if there is none, or GAVE_UP. */
  find(from: number): number {
    const shared = this.#shared,
      { bytes, end } = shared,
      whole = this.#whole;
    if (shared.full) return GAVE_UP;
    if (this.#parts.anchored && from > shared.start) return 0;
    for (let start = from; ;) {
      if (!this.#parts.anchored) start = whole.candidate(start);
      const stop = whole.longest(start, end);
      if (stop === GAVE_UP) return GAVE_UP;
      if (stop >= 0) {
        this.at[0] = start;
        this.at[1] = stop;
        return 1;
      }
      if (this.#parts.anchored || start >= end) return 0;
      // Many starts that fail late: one pass tells whether any of them can match.
      if (shared.steps < 0) return this.test(start) === 0 ? 0 : GAVE_UP;
      start += widthOf(bytes[start] ?? 0);
    }
  }
  /** Fills the groups of the match `find` found; false when the NFA must. */
  groups(): boolean {
    const { at } = this;
    at.fill(NONE, 2);
    if (this.#parts.groupCount === 0) return true;
    return this.#divide(this.#parts.root, at[0] ?? 0, at[1] ?? 0) && !this.#shared.full;
  }
  #hasGroup(node: Node): boolean {
    let has = this.#grouped.get(node);
    if (has === undefined) {
      has = hasGroup(node);
      this.#grouped.set(node, has);
    }
    return has;
  }
  #automaton(node: Node): Automaton {
    let automaton = this.#nodes.get(node);
    if (automaton === undefined) {
      automaton = new Automaton(this.#parts.compile(node), this.#shared, false);
      this.#nodes.set(node, automaton);
    }
    return automaton;
  }
  #rest(node: Node, key: number, make: () => Node): Node {
    let rests = this.#rests.get(node);
    if (rests === undefined) {
      rests = [];
      this.#rests.set(node, rests);
    }
    return (rests[key] ??= make());
  }
  /**
   * The last place from `least` that divides `begin … end` into a match of `left` and a match of
   * `right`, NONE or GAVE_UP.
   */
  #middle(left: Node, right: Node, begin: number, end: number, least: number): number {
    const shared = this.#shared;
    const need = Math.min(MAX_ENDS, end - begin + 1);
    if (this.#ends.length < need) {
      const size = Math.min(MAX_ENDS, Math.max(64, 2 * need));
      if (!shared.charge(4 * (size - this.#ends.length))) return GAVE_UP;
      this.#ends = new Int32Array(size);
    }
    const count = this.#automaton(left).longest(begin, end, this.#ends);
    if (count === GAVE_UP) return GAVE_UP;
    const rest = this.#automaton(right);
    for (let k = count - 1; k >= 0; k--) {
      const middle = this.#ends[k] ?? 0;
      if (middle < least) break;
      const stop = rest.longest(middle, end);
      if (stop === GAVE_UP || shared.steps < 0) return GAVE_UP;
      if (stop === end) return middle;
    }
    return NONE;
  }
  /**
   * Divides a match among the parts of `node` as the NFA's `#dissect` does (PostgreSQL's
   * `cdissect`): the first branch that fits, and the longest first part that lets the rest fit.
   */
  #divide(node: Node, begin: number, end: number): boolean {
    if (!this.#hasGroup(node)) return true;
    switch (node.kind) {
      case "group":
        this.at[2 * node.group] = begin;
        this.at[2 * node.group + 1] = end;
        return this.#divide(node.child, begin, end);
      case "alternative":
        for (const branch of node.children) {
          const stop = this.#automaton(branch).longest(begin, end);
          if (stop === GAVE_UP) return false;
          if (stop === end) return this.#divide(branch, begin, end);
        }
        return true;
      case "sequence": {
        const { children } = node,
          last = children.length - 1;
        for (let k = 0; k <= last; k++) {
          const child = children[k];
          if (child === undefined) continue;
          if (k === last) return this.#divide(child, begin, end);
          if (child.kind === "assert") continue;
          if (child.kind === "character") {
            begin += widthOf(this.#shared.bytes[begin] ?? 0);
            continue;
          }
          const rest = this.#rest(node, k, () =>
            k + 1 === last && children[last] !== undefined
              ? children[last]
              : { kind: "sequence", children: children.slice(k + 1) },
          );
          const middle = this.#middle(child, rest, begin, end, begin);
          if (middle === GAVE_UP) return false;
          if (middle < 0) return true;
          if (!this.#divide(child, begin, middle)) return false;
          if (!this.#hasGroup(rest)) return true;
          begin = middle;
        }
        return true;
      }
      case "repeat":
        return this.#divideRepeat(node, begin, end);
      default:
        return true;
    }
  }
  /** Only a repetition's last pass keeps its groups. */
  #divideRepeat(node: Node & { readonly kind: "repeat" }, begin: number, end: number): boolean {
    const { child, min, max } = node;
    if (max === 1 && (min === 1 || begin < end)) return this.#divide(child, begin, end);
    if (min > 0) {
      const before = this.#rest(node, 0, () => ({
        kind: "repeat",
        child,
        min: min - 1,
        max: max - 1,
      }));
      const middle = this.#middle(before, child, begin, end, begin);
      if (middle === GAVE_UP) return false;
      return middle < 0 || this.#divide(child, middle, end);
    }
    if (begin === end) {
      if (max === 0) return true;
      const stop = this.#automaton(child).longest(begin, end);
      return stop !== GAVE_UP && (stop !== end || this.#divide(child, begin, end));
    }
    let from = NONE,
      at = begin;
    for (let pass = 0; at < end && pass < max; pass++) {
      const left = max - pass - 1;
      const rest =
        max === Infinity
          ? node
          : this.#rest(node, left, () => ({ kind: "repeat", child, min: 0, max: left }));
      const middle = this.#middle(child, rest, at, end, at + 1);
      if (middle === GAVE_UP) return false;
      if (middle < 0) break;
      from = at;
      at = middle;
    }
    return from < 0 || this.#divide(child, from, at);
  }
}
