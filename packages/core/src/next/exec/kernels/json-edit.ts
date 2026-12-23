/**
 * JSON and JSONB functions that return a part of a document or an edited one, as batch kernels:
 * `#>` and `#>>` (json_extract_path…), `||` (jsonb_concat), `-` (jsonb_delete…) and jsonb_set.
 * Each result is spans of its arguments (json-spans.ts), so an edit never parses a document into
 * objects. PostgreSQL's jsonfuncs.c is the rule for every case; the differential is
 * testing/jsonb-functions-pglite.test.ts.
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector } from "../../vector/vector.js";
import {
  compareKeys,
  countMembers,
  isContainer,
  jsonError,
  JsonWalk,
  indexWithin,
  kindAt,
  OPEN_ARRAY,
  OPEN_OBJECT,
  QUOTE,
  spanOf,
  TextLists,
  type JsonValueSpan,
  type TextList,
} from "./jsonb-walk.js";
import { decodeJsonStringSync, skipSpaceSync, validateJsonSync } from "./json-scan.js";
import { SpanOut } from "./json-spans.js";
import {
  ascendingSelection,
  flatOf,
  isValidSlot,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const STACK_BYTES = 64;
const UTF8 = new TextDecoder("utf-8", { ignoreBOM: true });
const ascii = (text: string): Uint8Array => Uint8Array.from(text, (c) => c.charCodeAt(0));
const OPEN = ascii("[");
const CLOSE = ascii("]");
const OPEN_BRACE = ascii("{");
const CLOSE_BRACE = ascii("}");
const SEPARATOR = ascii(", ");
const KEY_SEPARATOR = ascii(": ");
const HEX = "0123456789abcdef";
const ESCAPES: Readonly<Record<number, number>> = {
  8: 98,
  9: 116,
  10: 110,
  12: 102,
  13: 114,
  34: 34,
  92: 92,
};

const valueOf = (walk: JsonWalk): JsonValueSpan => ({
  bytes: walk.bytes,
  start: walk.start,
  end: walk.end,
});

/** Writes `text` as a canonical JSON string into `out`; returns its length. */
function quoteInto(text: Uint8Array, out: Uint8Array): number {
  let at = 0;
  out[at++] = QUOTE;
  for (const byte of text) {
    const escape = ESCAPES[byte];
    if (escape !== undefined) {
      out[at++] = 92;
      out[at++] = escape;
    } else if (byte < 32) {
      for (const code of [92, 117, 48, 48]) out[at++] = code;
      out[at++] = HEX.charCodeAt(byte >> 4);
      out[at++] = HEX.charCodeAt(byte & 15);
    } else out[at++] = byte;
  }
  out[at++] = QUOTE;
  return at;
}

/** The value `path` names below `value`, or null. Duplicate JSON keys: the last match wins. */
function follow(value: JsonValueSpan, path: TextList, level: number): JsonValueSpan | null {
  if (level === path.items.length) return value;
  const kind = kindAt(value);
  if (!isContainer(kind)) return null;
  const walk = new JsonWalk();
  if (kind === OPEN_OBJECT) {
    const key = path.items[level];
    if (key == null) return null;
    let found: JsonValueSpan | null = null;
    walk.open(value);
    while (walk.next())
      if (walk.keyIs(key)) found = follow(valueOf(walk), path, level + 1) ?? found;
    return found;
  }
  let index = path.positions[level] ?? null;
  if (index === null || index === -0x80000000) return null;
  if (index < 0) index += countMembers(value, walk);
  if (index < 0) return null;
  walk.open(value);
  while (walk.next()) if (index-- === 0) return follow(valueOf(walk), path, level + 1);
  return null;
}

/** Whether `argument` is a list PostgreSQL's path and key functions refuse (2202E). */
function oneDimension(list: TextList): TextList {
  if (list.dimensions > 1) throw jsonError("wrong number of array subscripts", "2202E");
  return list;
}

class JsonEdit implements Compiled {
  readonly #out: SpanOut;
  readonly #arena: OutputArena;
  readonly #walk = new JsonWalk();
  readonly #other = new JsonWalk();
  readonly #lists = new TextLists();
  /** The nesting stack of `validateJsonSync`, for a `json` document. */
  #stack: Uint8Array;
  constructor(
    readonly type: PhysicalType,
    readonly fn: string,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    this.#arena = arena;
    this.#out = new SpanOut(type, arena);
    arena.take(STACK_BYTES);
    this.#stack = new Uint8Array(STACK_BYTES);
  }

  evaluate(batch: Batch, selection: Selection | null): Vector {
    const args = this.args.map((arg) => arg.evaluate(batch, selection));
    this.#lists.begin();
    return this.#out.build(batch.length, ascendingSelection(selection), (row) => {
      for (const arg of args) if (!isValidSlot(arg, row)) return false;
      return this.#write(args, row);
    });
  }

  #write(args: readonly Vector[], row: number): boolean {
    const [first, second, third, fourth] = args;
    if (first === undefined || second === undefined) throw new TypeError(`${this.fn}: arguments`);
    const value = spanOf(first, row);
    switch (this.fn) {
      case "json_extract_path":
      case "json_extract_path_text":
        return this.#path(first, value, this.#lists.read(second, row));
      case "jsonb_concat":
        this.#concat(value, spanOf(second, row));
        return true;
      case "jsonb_delete": {
        if (second.type.kind === "int32") {
          const data = flatOf(second).data;
          if (data.layout !== "i32") throw new TypeError("Expected an integer position");
          this.#deleteAt(value, data.values[slotIndex(second, row)] ?? 0);
          return true;
        }
        const key = spanOf(second, row);
        this.#deleteKeys(value, [key.bytes.subarray(key.start, key.end)]);
        return true;
      }
      case "jsonb_delete_keys":
        this.#deleteKeys(value, oneDimension(this.#lists.read(second, row)).items);
        return true;
      case "jsonb_set": {
        if (third === undefined || fourth === undefined) throw new TypeError("jsonb_set arguments");
        const create = flatOf(fourth).data;
        if (create.layout !== "bool") throw new TypeError("Expected a boolean");
        this.#set(
          value,
          oneDimension(this.#lists.read(second, row)),
          spanOf(third, row),
          create.values[slotIndex(fourth, row)] !== 0,
        );
        return true;
      }
      default:
        throw new TypeError(`Unknown JSON function ${this.fn}`);
    }
  }

  #add(value: JsonValueSpan): void {
    this.#out.add(value.bytes, value.start, value.end);
  }

  /** PostgreSQL reads a `json` document in full, so an escape no text can hold is an error. */
  #validate(value: JsonValueSpan): void {
    while (!validateJsonSync(value.bytes, value.start, value.end, true, this.#stack)) {
      const size = 4 * this.#stack.length;
      this.#arena.take(size - this.#stack.length);
      this.#stack = new Uint8Array(size);
    }
  }

  #path(document: Vector, value: JsonValueSpan, path: TextList): boolean {
    if (path.items.includes(null)) return false;
    if (document.type.kind === "json" && !document.type.binary) this.#validate(value);
    let found = follow(value, path, 0);
    if (found === null) return false;
    const { bytes } = found;
    if (path.items.length === 0) {
      // The whole document. A `json` one loses the space after it, and a scalar keeps the space
      // before it (PostgreSQL's get_worker).
      let { start, end } = found;
      while (end > start && (bytes[end - 1] ?? 0) <= 32) end--;
      if (isContainer(kindAt(found))) start = skipSpaceSync(bytes, start, end);
      found = { bytes, start, end };
    }
    if (this.type.kind === "text") {
      const start = skipSpaceSync(bytes, found.start, found.end);
      if (bytes[start] === 110) return false;
      if (bytes[start] === QUOTE) {
        if (indexWithin(bytes, 92, start, found.end) < 0)
          this.#out.add(bytes, start + 1, found.end - 1);
        else {
          const out = this.#out.scratch(found.end - start);
          this.#out.addScratch(decodeJsonStringSync(bytes, start, found.end, out));
        }
        return true;
      }
    }
    this.#add(found);
    return true;
  }

  #concat(a: JsonValueSpan, b: JsonValueSpan): void {
    const out = this.#out;
    const aKind = kindAt(a),
      bKind = kindAt(b);
    if (aKind === OPEN_OBJECT && bKind === OPEN_OBJECT) {
      this.#merge(a, b);
      return;
    }
    // Anything else joins two lists: an array's elements, or the one value itself.
    out.add(OPEN);
    const inner = (value: JsonValueSpan, kind: number): JsonValueSpan =>
      kind === OPEN_ARRAY
        ? { bytes: value.bytes, start: value.start + 1, end: value.end - 1 }
        : value;
    const left = inner(a, aKind),
      right = inner(b, bKind);
    this.#add(left);
    if (left.end > left.start && right.end > right.start) out.add(SEPARATOR);
    this.#add(right);
    out.add(CLOSE);
  }

  /** `{…} || {…}`: both objects' keys are in canonical order, and the right one's values win. */
  #merge(a: JsonValueSpan, b: JsonValueSpan): void {
    const out = this.#out;
    const left = this.#walk,
      right = this.#other;
    left.open(a);
    right.open(b);
    let hasLeft = left.next(),
      hasRight = right.next(),
      first = true;
    out.add(OPEN_BRACE);
    while (hasLeft || hasRight) {
      const order = !hasLeft
        ? 1
        : !hasRight
          ? -1
          : compareKeys(
              left.bytes,
              left.keyStart,
              left.keyEnd,
              right.bytes,
              right.keyStart,
              right.keyEnd,
            );
      const taken = order < 0 ? left : right;
      if (!first) out.add(SEPARATOR);
      first = false;
      out.add(taken.bytes, taken.keyStart, taken.end);
      if (order <= 0) hasLeft = left.next();
      if (order >= 0) hasRight = right.next();
    }
    out.add(CLOSE_BRACE);
  }

  /** Copies a container without the members `drop` names, given their walk and their place. */
  #without(
    value: JsonValueSpan,
    kind: number,
    drop: (walk: JsonWalk, at: number) => boolean,
  ): void {
    const out = this.#out;
    const walk = this.#walk;
    walk.open(value);
    out.add(kind === OPEN_OBJECT ? OPEN_BRACE : OPEN);
    // One span for each run of kept members.
    let start = -1,
      end = -1,
      wrote = false;
    const flush = (): void => {
      if (start < 0) return;
      if (wrote) out.add(SEPARATOR);
      out.add(value.bytes, start, end);
      wrote = true;
      start = -1;
    };
    for (let at = 0; walk.next(); at++) {
      if (drop(walk, at)) flush();
      else {
        if (start < 0) start = kind === OPEN_OBJECT ? walk.keyStart : walk.start;
        end = walk.end;
      }
    }
    flush();
    out.add(kind === OPEN_OBJECT ? CLOSE_BRACE : CLOSE);
  }

  /** `value - 'key'` and `value - ARRAY['key', …]`: members, or an array's equal strings. */
  #deleteKeys(value: JsonValueSpan, keys: ReadonlyArray<Uint8Array | null>): void {
    const kind = kindAt(value);
    if (!isContainer(kind)) throw jsonError("cannot delete from scalar", "22023");
    this.#without(value, kind, (walk) =>
      keys.some(
        (key) => key !== null && (kind === OPEN_OBJECT ? walk.keyIs(key) : walk.stringIs(key)),
      ),
    );
  }

  #deleteAt(value: JsonValueSpan, index: number): void {
    const kind = kindAt(value);
    if (!isContainer(kind)) throw jsonError("cannot delete from scalar", "22023");
    if (kind === OPEN_OBJECT)
      throw jsonError("cannot delete from object using integer index", "22023");
    const wanted = index < 0 ? index + countMembers(value, this.#walk) : index;
    this.#without(value, kind, (_, at) => at === wanted);
  }

  /** jsonb_set: the bytes before the change, the new value, and the bytes after it. */
  #set(value: JsonValueSpan, path: TextList, replacement: JsonValueSpan, create: boolean): void {
    if (!isContainer(kindAt(value))) throw jsonError("cannot set path in scalar", "22023");
    const { bytes, start, end } = value;
    const out = this.#out;
    /** Writes the document with `[from, to)` replaced by what `middle` appends. */
    const splice = (from: number, to: number, middle: () => void): void => {
      out.add(bytes, start, from);
      middle();
      out.add(bytes, to, end);
    };
    const walk = this.#walk;
    // PostgreSQL returns an empty document unchanged before it reads the path.
    if (path.items.length === 0 || (!create && countMembers(value, walk) === 0)) {
      this.#add(value);
      return;
    }
    let current = value;
    for (let level = 0; ; level++) {
      const last = level === path.items.length - 1;
      const key = path.items[level];
      if (key == null)
        throw jsonError(`path element at position ${String(level + 1)} is null`, "22004");
      const kind = kindAt(current);
      if (!isContainer(kind)) break;
      let index = 0;
      let count = 0;
      if (kind === OPEN_ARRAY) {
        const position = path.positions[level] ?? null;
        if (position === null)
          throw jsonError(
            `path element at position ${String(level + 1)} is not an integer: "${UTF8.decode(key)}"`,
            "22P02",
          );
        count = countMembers(current, walk);
        index = position < 0 ? position + count : position;
      }
      walk.open(current);
      let found = false;
      for (let at = 0; !found && walk.next(); at++)
        found = kind === OPEN_OBJECT ? walk.keyIs(key) : at === index;
      if (found) {
        if (last) {
          splice(walk.start, walk.end, () => {
            this.#add(replacement);
          });
          return;
        }
        current = valueOf(walk);
        continue;
      }
      if (!last || !create) break;
      if (kind === OPEN_OBJECT) this.#insertMember(current, key, replacement, splice);
      else {
        const at = index < 0 ? current.start + 1 : current.end - 1;
        splice(at, at, () => {
          if (index >= 0 && count > 0) out.add(SEPARATOR);
          this.#add(replacement);
          if (index < 0 && count > 0) out.add(SEPARATOR);
        });
      }
      return;
    }
    // The path names nothing here, and nothing may be created: the document is unchanged.
    this.#add(value);
  }

  /** Adds `"key": replacement` to `object`, which has no such key, at its canonical place. */
  #insertMember(
    object: JsonValueSpan,
    key: Uint8Array,
    replacement: JsonValueSpan,
    splice: (from: number, to: number, middle: () => void) => void,
  ): void {
    const quoted = new Uint8Array(6 * key.length + 2);
    const length = quoteInto(key, quoted);
    const walk = this.#walk;
    const out = this.#out;
    walk.open(object);
    let at = -1,
      members = false;
    while (at < 0 && walk.next()) {
      members = true;
      if (compareKeys(walk.bytes, walk.keyStart, walk.keyEnd, quoted, 0, length) > 0)
        at = walk.keyStart;
    }
    const before = at >= 0;
    if (!before) at = object.end - 1;
    splice(at, at, () => {
      if (!before && members) out.add(SEPARATOR);
      out.scratch(length).set(quoted.subarray(0, length));
      out.addScratch(length);
      out.add(KEY_SEPARATOR);
      this.#add(replacement);
      if (before) out.add(SEPARATOR);
    });
  }
}

export function compileJsonEdit(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  return new JsonEdit(type, fn, args, arena);
}
