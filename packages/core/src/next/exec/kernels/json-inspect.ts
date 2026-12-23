/**
 * JSON and JSONB functions with a fixed-width or short result, as batch kernels: json_typeof,
 * json_array_length, `@>` (jsonb_contains) and `?`, `?|`, `?&` (jsonb_exists…).
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import {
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
} from "./jsonb-walk.js";
import { VarlenTextOut } from "./text.js";
import { countIn, isValidSlot, rowsIn, type Compiled, type OutputArena } from "./vectors.js";

/** PostgreSQL refuses a document nested past its stack limit (54001) when it compares values. */
const MAX_COMPARE_DEPTH = 2000;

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

function sameScalar(a: JsonValueSpan, b: JsonValueSpan): boolean {
  let { end: aEnd } = a;
  let { end: bEnd } = b;
  const kind = a.bytes[a.start] ?? 0;
  if (kind !== b.bytes[b.start]) return false;
  if (kind === 45 || (kind >= 48 && kind <= 57)) {
    aEnd = significantEnd(a.bytes, a.start, aEnd);
    bEnd = significantEnd(b.bytes, b.start, bEnd);
  }
  const length = aEnd - a.start;
  if (length !== bEnd - b.start) return false;
  for (let k = 0; k < length; k++) if (a.bytes[a.start + k] !== b.bytes[b.start + k]) return false;
  return true;
}

function sameKey(a: JsonWalk, b: JsonWalk): boolean {
  const length = a.keyEnd - a.keyStart;
  if (length !== b.keyEnd - b.keyStart) return false;
  for (let k = 0; k < length; k++)
    if (a.bytes[a.keyStart + k] !== b.bytes[b.keyStart + k]) return false;
  return true;
}

const valueOf = (walk: JsonWalk): JsonValueSpan => ({
  bytes: walk.bytes,
  start: walk.start,
  end: walk.end,
});

/** Whether value `a` contains value `b` below the top level: the same kind, and b's parts in a. */
function containsValue(a: JsonValueSpan, b: JsonValueSpan, depth: number): boolean {
  const kind = b.bytes[b.start] ?? 0;
  if (!isContainer(kind)) return !isContainer(a.bytes[a.start] ?? 0) && sameScalar(a, b);
  if (a.bytes[a.start] !== kind) return false;
  if (depth > MAX_COMPARE_DEPTH) throw jsonError("stack depth limit exceeded", "54001");
  const outer = new JsonWalk(),
    inner = new JsonWalk();
  inner.open(b);
  if (kind === OPEN_OBJECT) {
    // Both objects' keys are in one order, so the outer walk never goes back.
    outer.open(a);
    while (inner.next()) {
      do if (!outer.next()) return false;
      while (!sameKey(outer, inner));
      if (!containsValue(valueOf(outer), valueOf(inner), depth + 1)) return false;
    }
    return true;
  }
  while (inner.next()) {
    const wanted = valueOf(inner);
    let found = false;
    outer.open(a);
    while (!found && outer.next()) found = containsValue(valueOf(outer), wanted, depth + 1);
    if (!found) return false;
  }
  return true;
}

/** `a @> b`: `containsValue`, and a top-level array also contains a scalar equal to an element. */
function contains(a: JsonValueSpan, b: JsonValueSpan, walk: JsonWalk): boolean {
  if (a.bytes[a.start] !== OPEN_ARRAY || isContainer(b.bytes[b.start] ?? 0))
    return containsValue(a, b, 0);
  walk.open(a);
  while (walk.next()) if (sameScalar(valueOf(walk), b)) return true;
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
    if (this.fn === "jsonb_contains") return +contains(value, spanOf(second, row), walk);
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
