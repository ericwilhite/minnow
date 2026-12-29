/**
 * Type resolution as PostgreSQL does it, over the IR's function table (ir/functions.ts): typed
 * expressions, untyped constants and placeholders, implicit / assignment / explicit coercion,
 * common types (CASE, COALESCE, comparison operands) and overload choice.
 */
import { isMinted } from "../../engine/minted-names.js";
import type { Expression } from "../../plan/model.js";
import {
  explicitCastAllowed,
  FUNCTIONS,
  IMPLICIT_CASTS,
  PREFERRED_TYPES,
  physicalTypeOfSql,
  sqlTypeOf,
  type Overload,
  type SqlType,
} from "../ir/functions.js";
import type { ScalarExpr } from "../ir/ir.js";
import { integerInput, MICROS_PER_DAY, samePhysicalType, type PhysicalType } from "../types.js";
import { numericInput } from "../numeric.js";
import {
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
} from "../temporal.js";
import {
  encodeArrayValue,
  MAX_ARRAY_DIMENSIONS,
  type ArrayElement,
} from "../vector/array-value.js";
import {
  evalActiveScalarConst,
  readsJsonNow,
  type ScalarConstResult,
} from "./active-const-eval.js";
import { PlanningError, unsupported } from "./errors.js";
import { plainDecimal, plainInput, plainNumeric } from "./plain-input.js";
import { sqlTypeName } from "./result.js";

const UTF8_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });
import {
  boolLiteral,
  bytesLiteral,
  decimalLiteral,
  floatLiteral,
  integerLiteral,
  integerLiteralValue,
  nullLiteral,
  numericSpecialLiteral,
  textLiteral,
  timestampLiteral,
} from "./literals.js";

export interface OrderCastTag {
  readonly tag: "text" | "varchar" | "unknown";
  readonly inner?: ScalarExpr;
}

const unfoldedExprByFolded = new WeakMap<ScalarExpr, ScalarExpr>();
const orderCastTagByExpr = new WeakMap<ScalarExpr, OrderCastTag>();
const orderOriginByExpr = new WeakMap<ScalarExpr, unknown>();
const windowWrapperInfoByRel = new WeakMap<
  object,
  { readonly base: unknown; readonly windows: readonly unknown[] }
>();

/** Records the underlying base relation and analyzed window specs of a synthetic `lowerWindowed` wrapper. */
export function rememberWindowWrapperInfo(
  rel: object,
  base: unknown,
  windows: readonly unknown[],
): void {
  windowWrapperInfoByRel.set(rel, { base, windows });
}

/** Records the pre-constant-folding ScalarExpr so ORDER BY alias matching sees `1 + 0` != `1`. */
export function rememberUnfoldedExpr(folded: ScalarExpr, original: ScalarExpr): void {
  unfoldedExprByFolded.set(folded, original);
}

/** Returns the pre-constant-folding ScalarExpr when folded, else `expr`. */
export function unfoldedScalarExpr(expr: ScalarExpr): ScalarExpr {
  return unfoldedExprByFolded.get(expr) ?? expr;
}

/** Records a PostgreSQL `text` ↔ `varchar` relabel or untyped-literal tag for ORDER BY matching. */
export function rememberOrderCastTag(
  expr: ScalarExpr,
  tag: "text" | "varchar" | "unknown",
  inner?: ScalarExpr,
): void {
  orderCastTagByExpr.set(expr, inner === undefined ? { tag } : { tag, inner });
}

export function orderCastTagOf(expr: ScalarExpr): OrderCastTag | undefined {
  return orderCastTagByExpr.get(expr);
}

/** Memoized lazy thunk for ORDER BY / GROUP BY equivalence metadata; never forced unless compared. */
export function lazyOrderOrigin<T>(compute: () => T): { readonly __decorrelatedThunk: () => T } {
  let cached: T | undefined;
  let computed = false;
  return {
    __decorrelatedThunk: () => {
      if (!computed) {
        cached = compute();
        computed = true;
      }
      return cached as T;
    },
  };
}

/** Records the underlying window/aggregate/pass-through origin of a synthetic column reference. */
export function rememberOrderOrigin(expr: ScalarExpr, origin: unknown): void {
  orderOriginByExpr.set(expr, origin);
}

export function orderOriginOf(expr: ScalarExpr): unknown {
  return orderOriginByExpr.get(expr);
}

/** What `canonicalizeRelForOrder` made: only origins read these, so two origins may share one. */
const canonicalForOrder = new WeakSet();

/**
 * Strips sequential operator IDs / minted output names from a lowered IR relation or scalar
 * expression and substitutes bound correlation parameter slots with their outer expressions so
 * two semantically identical subqueries compare equal in `sameOrderExpression`.
 *
 * A nested subquery is reached twice: from its operator, and from the origin of its result
 * column. So each object is made canonical once (`done`), and a canonical one that has nothing
 * left to substitute is shared. Copied each time, origins would double with every level.
 */
export function canonicalizeRelForOrder(
  value: unknown,
  slotToOuter: ReadonlyMap<number, unknown>,
): unknown {
  return canonical(value, slotToOuter, new Map());
}

function canonical(
  value: unknown,
  slotToOuter: ReadonlyMap<number, unknown>,
  done: Map<object, unknown>,
): unknown {
  if (value === null || value === undefined || typeof value !== "object") return value;
  if (ArrayBuffer.isView(value)) return value;
  const known = done.get(value);
  if (known !== undefined) return known;
  const made = canonicalObject(value, slotToOuter, done);
  done.set(value, made);
  if (made !== null && typeof made === "object") canonicalForOrder.add(made);
  return made;
}

function canonicalObject(
  value: object,
  slotToOuter: ReadonlyMap<number, unknown>,
  done: Map<object, unknown>,
): unknown {
  const shared = canonicalForOrder.has(value);
  if (Array.isArray(value)) {
    const items = value.map((item) => canonical(item, slotToOuter, done));
    return shared && items.every((item, at) => item === value[at]) ? value : items;
  }
  const obj = value as Record<string, unknown>;
  const winWrap = windowWrapperInfoByRel.get(obj);
  if (winWrap !== undefined) {
    return {
      __windowWrapper: true,
      base: canonical(winWrap.base, slotToOuter, done),
      windows: canonical(winWrap.windows, slotToOuter, done),
    };
  }
  if ("__decorrelatedThunk" in obj && typeof obj.__decorrelatedThunk === "function") {
    return canonical((obj.__decorrelatedThunk as () => unknown)(), slotToOuter, done);
  }
  if (obj.op === "param" && typeof obj.slot === "number") {
    const outerExpr = slotToOuter.get(obj.slot);
    if (outerExpr !== undefined) {
      return typeof outerExpr === "object" && outerExpr !== null && "__applyBinding" in outerExpr
        ? outerExpr
        : { __pendingOuter: outerExpr };
    }
  }
  let changed = !shared;
  const out: Record<string, unknown> = {};
  // The slots an `apply` binds, for its inner relation; a canonical one names none any more.
  const bound = new Map<number, unknown>();
  let bindings: unknown[] | null = null;
  if (obj.op === "apply" && Array.isArray(obj.bindings)) {
    bindings = obj.bindings.map(
      (binding: { readonly slot?: number; readonly expr?: unknown }, i) => {
        if (typeof binding.slot === "number") {
          bound.set(binding.slot, { __applyBinding: i });
          changed = true;
        }
        const expr = canonical(binding.expr, slotToOuter, done);
        if (expr !== binding.expr) changed = true;
        return { expr };
      },
    );
  }
  const isWinOrigin = "__win" in obj;
  for (const [key, entry] of Object.entries(obj)) {
    if (
      (key === "id" && typeof obj.op === "string") ||
      (bindings === null && key === "name" && typeof entry === "string" && isMinted(entry)) ||
      // Inside separate subqueries, PostgreSQL equal() compares analyzed WindowClauses rather than
      // raw WindowDef syntax (so `ORDER BY id`, `qv.id`, `"id"`, `id::int`, `id ASC`, `NULLS LAST`
      // match across subqueries while still remaining distinct within the same query block).
      (bindings === null && isWinOrigin && (key === "partition" || key === "order"))
    ) {
      changed = true;
      continue;
    }
    if (bindings !== null && key === "bindings") {
      out[key] = bindings;
      continue;
    }
    out[key] =
      bound.size > 0 && key === "inner"
        ? canonical(entry, new Map([...slotToOuter, ...bound]), new Map())
        : canonical(entry, slotToOuter, done);
    if (out[key] !== entry) changed = true;
  }
  if (typeof obj.op === "string" && bindings === null) {
    const sOrig = obj as unknown as ScalarExpr;
    const sOut = out as unknown as ScalarExpr;
    const tag = orderCastTagOf(sOrig);
    if (tag !== undefined) {
      const inner =
        tag.inner === undefined
          ? undefined
          : (canonical(tag.inner, slotToOuter, done) as ScalarExpr);
      if (inner !== tag.inner) changed = true;
      rememberOrderCastTag(sOut, tag.tag, inner);
    }
    const unf = unfoldedScalarExpr(sOrig);
    if (unf !== sOrig) {
      const unfolded = canonical(unf, slotToOuter, done) as ScalarExpr;
      if (unfolded !== unf) changed = true;
      rememberUnfoldedExpr(sOut, unfolded);
    }
    const orig = orderOriginOf(sOrig);
    if (orig !== undefined) {
      const origin = canonical(orig, slotToOuter, done);
      if (origin !== orig) changed = true;
      rememberOrderOrigin(sOut, origin);
    }
  }
  return changed ? out : value;
}

/**
 * PostgreSQL `findTargetlistEntrySQL92` / `addTargetToSortList` equivalence:
 * preserves `text` ↔ `varchar` relabel tags, untyped literal tags, pre-fold expressions
 * (`1 + 0` ≠ `1`, `-1::int` ≠ `(-1)::int`), and underlying window / aggregate / subquery origins.
 * Handles BigInt and TypedArrays directly without JSON serialization.
 */
export function sameOrderExpression(
  a: unknown,
  b: unknown,
  resolveDecorrelated?: (expr: Expression) => unknown,
): boolean {
  while (
    a !== null &&
    typeof a === "object" &&
    "__decorrelatedThunk" in a &&
    typeof (a as { readonly __decorrelatedThunk?: unknown }).__decorrelatedThunk === "function"
  ) {
    a = (a as { readonly __decorrelatedThunk: () => unknown }).__decorrelatedThunk();
  }
  while (
    b !== null &&
    typeof b === "object" &&
    "__decorrelatedThunk" in b &&
    typeof (b as { readonly __decorrelatedThunk?: unknown }).__decorrelatedThunk === "function"
  ) {
    b = (b as { readonly __decorrelatedThunk: () => unknown }).__decorrelatedThunk();
  }
  if (a !== null && typeof a === "object" && b !== null && typeof b === "object") {
    const sa = a as ScalarExpr;
    const sb = b as ScalarExpr;
    const tagA = orderCastTagOf(sa);
    const tagB = orderCastTagOf(sb);
    if (tagA !== undefined || tagB !== undefined) {
      if (tagA?.tag !== tagB?.tag) return false;
      if (
        tagA !== undefined &&
        tagB !== undefined &&
        (tagA.inner !== undefined || tagB.inner !== undefined)
      ) {
        if (tagA.inner === undefined || tagB.inner === undefined) return false;
        return sameOrderExpression(tagA.inner, tagB.inner, resolveDecorrelated);
      }
    }
    const ua = unfoldedScalarExpr(sa);
    const ub = unfoldedScalarExpr(sb);
    if (ua !== sa || ub !== sb) return sameOrderExpression(ua, ub, resolveDecorrelated);
    const unwrapOrigin = (raw: unknown): unknown => {
      let current = raw;
      while (current !== null && typeof current === "object") {
        if (
          "__decorrelatedThunk" in current &&
          typeof (current as { readonly __decorrelatedThunk?: unknown }).__decorrelatedThunk ===
            "function"
        ) {
          current = (
            current as { readonly __decorrelatedThunk: () => unknown }
          ).__decorrelatedThunk();
          continue;
        }
        if (resolveDecorrelated !== undefined && "__decorrelatedExpr" in current) {
          current = resolveDecorrelated(
            (current as { readonly __decorrelatedExpr: Expression }).__decorrelatedExpr,
          );
          continue;
        }
        break;
      }
      return current;
    };
    const oa = unwrapOrigin(orderOriginOf(sa));
    const ob = unwrapOrigin(orderOriginOf(sb));
    if (oa !== undefined || ob !== undefined) {
      return sameOrderExpression(oa ?? sa, ob ?? sb, resolveDecorrelated);
    }
  }
  return sameStructure(a, b, (x, y) => sameOrderExpression(x, y, resolveDecorrelated));
}

/** Structural equality over plain values, typed arrays, and own-property objects. */
export function sameStructure(
  a: unknown,
  b: unknown,
  recurse: (x: unknown, y: unknown) => boolean,
): boolean {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== "object" || typeof b !== "object") return false;
  if (ArrayBuffer.isView(a) || ArrayBuffer.isView(b)) {
    if (
      !ArrayBuffer.isView(a) ||
      !ArrayBuffer.isView(b) ||
      a.constructor !== b.constructor ||
      a.byteLength !== b.byteLength
    )
      return false;
    const x = new Uint8Array(a.buffer, a.byteOffset, a.byteLength),
      y = new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
    for (let i = 0; i < x.length; i++) if (x[i] !== y[i]) return false;
    return true;
  }
  const x = Object.entries(a),
    y = Object.entries(b);
  return (
    x.length === y.length &&
    x.every(
      ([key, value]) =>
        Object.hasOwn(b, key) && recurse(value, (b as Record<string, unknown>)[key]),
    )
  );
}

/**
 * A lowered expression. `pending` marks a value whose type the context decides (PostgreSQL's
 * `unknown`): a string constant, a bare NULL, or a placeholder not yet typed by its position.
 * Its `expr` is a placeholder (text) until `coerce` or `settle` fixes it.
 */
export interface Typed {
  /** Internal composite rendered as JSON bytes only for a later JSON consumer. */
  readonly record?: true;
  /** PostgreSQL `varchar` (OID 1043) vs `text` (OID 25) distinction for ORDER BY cast matching. */
  readonly varchar?: true;
  readonly expr: ScalarExpr;
  readonly nullable: boolean;
  /** Renders as a JS bigint (lower/result.ts). */
  readonly big: boolean;
  readonly pending?:
    | { readonly kind: "text"; readonly text: string }
    | { readonly kind: "null" }
    | { readonly kind: "param"; readonly index: number };
}

const NO_TYPES: ReadonlyArray<PhysicalType | null> = [];

/** Placeholder types by `$n` index, fixed by the first position that types each one. */
export class ParameterTypes {
  readonly #types: Array<PhysicalType | null>;
  /** The placeholders the statement's text names (`namedPlaceholders`); null: all of them. */
  readonly #named: ReadonlySet<number> | null;
  constructor(
    count: number,
    fixed: ReadonlyArray<PhysicalType | null> = [],
    named: ReadonlySet<number> | null = null,
  ) {
    this.#types = Array.from({ length: count }, (_, index) => fixed[index] ?? null);
    this.#named = named;
  }
  get count(): number {
    return this.#types.length;
  }
  type(index: number): PhysicalType | null {
    return this.#types[index] ?? null;
  }
  fix(index: number, type: PhysicalType): PhysicalType {
    if (index >= this.#types.length)
      throw new PlanningError(`There is no parameter $${String(index + 1)}`, "42P02");
    const current = this.#types[index] ?? null;
    if (current !== null) return current;
    this.#types[index] = type;
    return type;
  }
  /** The types fixed so far, for `restore`. */
  snapshot(): ReadonlyArray<PhysicalType | null> {
    return this.#types.length === 0 ? NO_TYPES : [...this.#types];
  }
  /** Back to a `snapshot`: the types a failed lowering fixed are unfixed. */
  restore(snapshot: ReadonlyArray<PhysicalType | null>): void {
    for (let i = 0; i < this.#types.length; i++) this.#types[i] = snapshot[i] ?? null;
  }
  /**
   * Every placeholder's type; one the statement names but nothing fixed is `text`. One below the
   * highest it names that its text never names, with no declared type, has none: PostgreSQL refuses
   * it, "could not determine data type of parameter $n" (42P18), for the first such `$n`. Decided by
   * the text, not by the expressions lowered: an unused CTE, or a subquery's column nothing reads,
   * is not lowered, and its placeholders were refused 42P18 where PostgreSQL types them text.
   */
  settled(): PhysicalType[] {
    return this.#types.map((type, index) => {
      if (type !== null) return type;
      if (this.#named !== null && !this.#named.has(index))
        throw new PlanningError(
          `could not determine data type of parameter $${String(index + 1)}`,
          "42P18",
        );
      return { kind: "text" };
    });
  }
}

/** The type with its modifiers dropped (numeric(p, s) → numeric, varchar(n) → text). */
export function baseType(type: PhysicalType): PhysicalType {
  if (type.kind === "decimal") return { kind: "decimal", precision: null, scale: null };
  if (type.kind === "text") return { kind: "text" };
  return type;
}

/** CHAR(n) or CHAR: a type of its own to PostgreSQL (bpchar), beside text and varchar. */
export function isChar(type: PhysicalType): boolean {
  return type.kind === "text" && type.fixed === true;
}

function sameBase(left: PhysicalType, right: PhysicalType): boolean {
  return samePhysicalType(baseType(left), baseType(right));
}

export function canImplicitlyCast(from: PhysicalType, to: PhysicalType): boolean {
  if (sameBase(from, to)) return true;
  if (from.kind === "array" && to.kind === "array")
    return canImplicitlyCast(from.element, to.element);
  const source = sqlTypeOf(from);
  const target = sqlTypeOf(to);
  return source !== null && target !== null && (IMPLICIT_CASTS[source] ?? []).includes(target);
}

const NUMERIC_KINDS = new Set(["int32", "int64", "float32", "float64", "decimal"]);

/** PostgreSQL's assignment context: implicit casts, numeric narrowing, anything to text. */
export function canAssign(from: PhysicalType, to: PhysicalType): boolean {
  if (canImplicitlyCast(from, to)) return true;
  if (NUMERIC_KINDS.has(from.kind) && NUMERIC_KINDS.has(to.kind)) return true;
  if (to.kind === "text") return true;
  if (
    from.kind === "timestamp" &&
    (to.kind === "date" || to.kind === "time" || to.kind === "timestamp")
  )
    return true;
  if (from.kind === "json" && to.kind === "json") return true;
  return false;
}

export type CoercionContext = "implicit" | "assignment" | "explicit";

function typeName(type: PhysicalType): string {
  return sqlTypeOf(type) ?? type.kind;
}

function parseByteaInput(text: string): Uint8Array {
  if (text.startsWith("\\x")) {
    const hex = text.slice(2);
    if (hex.length % 2 !== 0 || !/^[0-9a-fA-F]*$/u.test(hex)) {
      throw new PlanningError(`invalid input syntax for type bytea`, "22P02");
    }
    const bytes = new Uint8Array(hex.length / 2);
    for (let i = 0; i < bytes.length; i += 1) {
      bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    }
    return bytes;
  }
  const encoder = new TextEncoder();
  const out: number[] = [];
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (ch === undefined) break;
    if (ch === "\\") {
      const next = text[i + 1];
      if (next === "\\") {
        out.push(0x5c);
        i += 1;
        continue;
      }
      const d1 = text[i + 1];
      const d2 = text[i + 2];
      const d3 = text[i + 3];
      if (
        d1 !== undefined &&
        d2 !== undefined &&
        d3 !== undefined &&
        d1 >= "0" &&
        d1 <= "3" &&
        d2 >= "0" &&
        d2 <= "7" &&
        d3 >= "0" &&
        d3 <= "7"
      ) {
        out.push(Number.parseInt(d1 + d2 + d3, 8));
        i += 3;
        continue;
      }
      throw new PlanningError(`invalid input syntax for type bytea`, "22P02");
    }
    const codePoint = text.codePointAt(i);
    if (codePoint === undefined) break;
    const unit = String.fromCodePoint(codePoint);
    if (codePoint > 0xffff) i += 1;
    for (const byte of encoder.encode(unit)) out.push(byte);
  }
  return Uint8Array.from(out);
}

const ARRAY_TEXT_ENCODER = new TextEncoder();

const COERCE_BOOL_TRUE = new Set(["t", "tr", "tru", "true", "y", "ye", "yes", "on", "1"]);
const COERCE_BOOL_FALSE = new Set(["f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0"]);

function trimAsciiBoolSpace(raw: string): string {
  let start = 0;
  let end = raw.length;
  while (start < end) {
    const c = raw.charCodeAt(start);
    if (c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0b || c === 0x0c || c === 0x0d) start++;
    else break;
  }
  while (end > start) {
    const c = raw.charCodeAt(end - 1);
    if (c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0b || c === 0x0c || c === 0x0d) end--;
    else break;
  }
  return start === 0 && end === raw.length ? raw : raw.slice(start, end);
}

function parsePgArrayLiteral(
  source: string,
  type: Extract<PhysicalType, { kind: "array" }>,
): ScalarExpr {
  const trimmed = source.trim();
  if (!trimmed.startsWith("{") || !trimmed.endsWith("}"))
    throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
  if (trimmed === "{}") {
    const bytes = encodeArrayValue(type.element, {
      dimensions: [],
      lowerBounds: [],
      elements: [],
    });
    return {
      op: "literal",
      type,
      value: {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
      },
    };
  }
  const len = trimmed.length;
  let pos = 0;
  const skipWs = (): void => {
    while (pos < len) {
      const c = trimmed.charCodeAt(pos);
      if (c === 32 || c === 9 || c === 10 || c === 13) pos++;
      else break;
    }
  };
  const dimensions: number[] = [];
  const rawElements: Array<{ readonly text: string; readonly quoted: boolean } | null> = [];
  let leafDepth: number | null = null;

  const parseGroup = (depth: number): void => {
    if (depth >= MAX_ARRAY_DIMENSIONS)
      throw new PlanningError(
        `number of array dimensions exceeds the maximum allowed (${String(MAX_ARRAY_DIMENSIONS)})`,
        "54000",
      );
    if (trimmed[pos] !== "{")
      throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
    pos++;
    skipWs();
    if (trimmed[pos] === "}") {
      pos++;
      if (leafDepth === null) leafDepth = depth;
      else if (leafDepth !== depth)
        throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
      if (dimensions[depth] === undefined) dimensions[depth] = 0;
      else if (dimensions[depth] !== 0)
        throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
      return;
    }
    let count = 0;
    const expectSub = trimmed[pos] === "{";
    if (expectSub) {
      if (leafDepth !== null && depth >= leafDepth)
        throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
    } else {
      if (leafDepth === null) leafDepth = depth;
      else if (leafDepth !== depth)
        throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
    }
    for (;;) {
      skipWs();
      if (expectSub) {
        if (trimmed[pos] !== "{")
          throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
        parseGroup(depth + 1);
      } else {
        if (trimmed[pos] === "{")
          throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
        if (trimmed[pos] === '"') {
          pos++;
          let out = "";
          let closed = false;
          while (pos < len) {
            const ch = trimmed[pos++];
            if (ch === "\\") {
              if (pos >= len)
                throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
              out += trimmed[pos++] ?? "";
            } else if (ch === '"') {
              closed = true;
              break;
            } else {
              out += ch ?? "";
            }
          }
          if (!closed) throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
          rawElements.push({ text: out, quoted: true });
        } else {
          const start = pos;
          let out = "";
          while (pos < len) {
            const ch = trimmed[pos];
            if (ch === "," || ch === "}") break;
            if (ch === "\\") {
              pos++;
              if (pos >= len)
                throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
              out += trimmed[pos++] ?? "";
            } else if (ch === '"' || ch === "{") {
              throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
            } else {
              out += ch ?? "";
              pos++;
            }
          }
          const token = out.trim();
          if (pos === start || token.length === 0)
            throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
          if (token.toUpperCase() === "NULL") rawElements.push(null);
          else rawElements.push({ text: token, quoted: false });
        }
      }
      count++;
      skipWs();
      if (trimmed[pos] === ",") {
        pos++;
        continue;
      }
      if (trimmed[pos] === "}") {
        pos++;
        break;
      }
      throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
    }
    if (dimensions[depth] === undefined) dimensions[depth] = count;
    else if (dimensions[depth] !== count)
      throw new PlanningError(`malformed array literal: "${source}"`, "22P02");
  };

  parseGroup(0);
  skipWs();
  if (pos !== len) throw new PlanningError(`malformed array literal: "${source}"`, "22P02");

  const elemType = type.element;
  const elements: Array<ArrayElement | null> = rawElements.map((entry) => {
    if (entry === null) return null;
    const t = entry.text;
    switch (elemType.kind) {
      case "text":
        return ARRAY_TEXT_ENCODER.encode(t);
      case "enum":
        if (!elemType.labels.includes(t))
          throw new PlanningError(`invalid input value for enum ${elemType.name}: "${t}"`, "22P02");
        return ARRAY_TEXT_ENCODER.encode(t);
      case "bytes":
        return parseByteaInput(t);
      case "bool": {
        const w = trimAsciiBoolSpace(t).toLowerCase();
        if (COERCE_BOOL_TRUE.has(w)) return true;
        if (COERCE_BOOL_FALSE.has(w)) return false;
        throw new PlanningError(`invalid input syntax for type boolean: "${t}"`, "22P02");
      }
      case "int32":
      case "int64": {
        const v = integerInput(t, elemType.kind === "int64" ? 64 : elemType.bits);
        if (v === "22P02")
          throw new PlanningError(
            `invalid input syntax for type ${operandName(elemType)}: "${t}"`,
            "22P02",
          );
        if (v === "22003")
          throw new PlanningError(
            `value "${t}" is out of range for type ${operandName(elemType)}`,
            "22003",
          );
        return elemType.kind === "int64" ? v : Number(v);
      }
      case "float32":
      case "float64": {
        const s = t.trim().toLowerCase();
        let n: number;
        if (s === "nan") n = Number.NaN;
        else if (s === "infinity" || s === "+infinity" || s === "inf" || s === "+inf") n = Infinity;
        else if (s === "-infinity" || s === "-inf") n = -Infinity;
        else {
          n = Number(t.trim());
          if (Number.isNaN(n) || t.trim() === "")
            throw new PlanningError(
              `invalid input syntax for type ${operandName(elemType)}: "${t}"`,
              "22P02",
            );
        }
        return elemType.kind === "float32" ? Math.fround(n) : n;
      }
      case "decimal": {
        const d = numericInput(t);
        if (d === "22P02")
          throw new PlanningError(`invalid input syntax for type numeric: "${t}"`, "22P02");
        if (d === "22003") throw new PlanningError("value overflows numeric format", "22003");
        return typeof d === "string"
          ? { coefficient: 0n, scale: 0, special: d }
          : { coefficient: d.coefficient, scale: d.scale };
      }
      default:
        throw unsupported("function", `array literal of ${elemType.kind}`);
    }
  });

  const finalDims = elements.length === 0 ? [] : dimensions;
  const bytes = encodeArrayValue(elemType, {
    dimensions: finalDims,
    lowerBounds: finalDims.map(() => 1),
    elements,
  });
  return {
    op: "literal",
    type,
    value: {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
    },
  };
}

function isJsonText(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/**
 * A pending constant as a constant of `type`: folded when lowering knows the value exactly, else
 * cast by the executor in `context` (an assignment never truncates: SQLSTATE 22001).
 */
function constantOf(text: string, type: PhysicalType, context: CoercionContext): ScalarExpr {
  const assignment = context === "assignment";
  switch (type.kind) {
    case "array":
      return parsePgArrayLiteral(text, type);
    case "enum":
      if (!type.labels.includes(text))
        throw new PlanningError(`invalid input value for enum ${type.name}: "${text}"`, "22P02");
      return textLiteral(text, type);
    case "json":
      if (!type.binary) {
        // Syntax validation only; retain duplicates, number spellings and whitespace.
        if (!isJsonText(text))
          throw new PlanningError("invalid input syntax for type json", "22P02");
        return textLiteral(text, type);
      }
      // jsonb input reports its first defect in text order with its own codes (22P05 for
      // \u0000): its cast checks it (exec/kernels/jsonb-canonical.ts), now unless that takes
      // long and the runtime's own parser accepts it.
      return !readsJsonNow(text) && isJsonText(text)
        ? castTo(textLiteral(text), type, assignment)
        : jsonbConstant(text, type, assignment);
    case "uuid":
      // PostgreSQL's uuid input: 32 hex digits, a hyphen allowed after any group of four, the
      // whole optionally in braces.
      if (!/^(?:\{[0-9a-f]{4}(?:-?[0-9a-f]{4}){7}\}|[0-9a-f]{4}(?:-?[0-9a-f]{4}){7})$/iu.test(text))
        throw new PlanningError(`invalid input syntax for type uuid: "${text}"`, "22P02");
      return castTo(textLiteral(text), type, assignment);
    case "bytes":
      return bytesLiteral(parseByteaInput(text));
    case "text":
      return type.maxLength === undefined
        ? textLiteral(text, type)
        : textInput(text, type, assignment);
    case "bool": {
      const word = trimAsciiBoolSpace(text).toLowerCase();
      if (COERCE_BOOL_TRUE.has(word)) return boolLiteral(true);
      if (COERCE_BOOL_FALSE.has(word)) return boolLiteral(false);
      throw new PlanningError(`invalid input syntax for type boolean: "${text}"`, "22P02");
    }
    case "int32":
    case "int64": {
      const value = integerInput(text, type.kind === "int64" ? 64 : type.bits);
      if (value === "22P02")
        throw new PlanningError(
          `invalid input syntax for type ${operandName(type)}: "${text}"`,
          "22P02",
        );
      const literal = value === "22003" ? null : integerLiteral(value, type);
      if (literal === null)
        throw new PlanningError(
          `value "${text}" is out of range for type ${operandName(type)}`,
          "22003",
        );
      return literal;
    }
    case "decimal": {
      // numeric_in (types.ts `numericInput`); a declared precision and scale is the executor's
      // cast of that value.
      const input = numericInput(text);
      if (input === "22P02")
        throw new PlanningError(`invalid input syntax for type numeric: "${text}"`, "22P02");
      if (input === "22003") throw new PlanningError("value overflows numeric format", "22003");
      const value = (of?: PhysicalType) =>
        typeof input === "string"
          ? numericSpecialLiteral(input, of)
          : decimalLiteral(input.coefficient, input.scale, of);
      if (type.scale === null) return value(type);
      const fits = typeof input !== "string" && plainNumeric(input.coefficient, input.scale, type);
      return assignment && !fits
        ? inputCast(value(), type, true)
        : castTo(value(), type, assignment);
    }
    default:
      return textInput(text, type, assignment);
  }
}

/**
 * The cast of a constant to `type`, checked now with the executor's own kernel. PostgreSQL calls
 * the type's input function while it analyses the statement (`coerce_type`), so a malformed
 * constant fails even where no row reaches it: `WHERE false AND ts = 'bad'` is 22007.
 */
function inputCast(constant: ScalarExpr, type: PhysicalType, assignment: boolean): ScalarExpr {
  const cast = castTo(constant, type, assignment);
  readInput(cast);
  return cast;
}

/** What the executor's kernel reads now; its refusal of a malformed constant is the statement's. */
function readInput(cast: ScalarExpr): ScalarConstResult | undefined {
  const input = evalActiveScalarConst(cast, true);
  if (input?.ok === false && input.error?.sqlState.startsWith("22") === true)
    throw new PlanningError(input.error.message, input.error.sqlState);
  return input;
}

/** The cast of a quoted constant, checked now where its text does not say that it is well formed. */
const textInput = (text: string, type: PhysicalType, assignment: boolean): ScalarExpr =>
  plainInput(text, type)
    ? castTo(textLiteral(text), type, assignment)
    : inputCast(textLiteral(text), type, assignment);

/**
 * A quoted jsonb constant: the value that is read now, so that no row reads it again. One that is
 * much longer than its text (`1e10000`) stays a cast, whose rows release it.
 */
function jsonbConstant(text: string, type: PhysicalType, assignment: boolean): ScalarExpr {
  const cast = castTo(textLiteral(text), type, assignment);
  const input = readInput(cast);
  if (input?.ok !== true || input.json === undefined) return cast;
  return input.json.length <= 2 * text.length ? textLiteral(input.json, type) : cast;
}

function castTo(
  expr: ScalarExpr,
  type: PhysicalType,
  assignment = false,
  implicit = false,
): ScalarExpr {
  if (assignment) return { op: "cast", input: expr, type, assignment: true };
  if (implicit) return { op: "cast", input: expr, type, implicit: true };
  return { op: "cast", input: expr, type };
}

/**
 * `typed` as a value of exactly `type`, or a `PlanningError` (42804) when the context does not
 * allow the cast. Pending constants become constants of `type`; a pending placeholder takes
 * `type` (its first typing position, as in PostgreSQL). Integer constants are folded when they
 * fit, so keys stay constants.
 */
export function coerce(
  typed: Typed,
  type: PhysicalType,
  context: CoercionContext,
  parameters: ParameterTypes,
): Typed {
  const pending = typed.pending;
  const int64 = type.kind === "int64";
  if (
    pending === undefined &&
    type.kind === "json" &&
    !type.binary &&
    typed.expr.op === "literal" &&
    typed.expr.type.kind === "text" &&
    typed.expr.value.validity === null &&
    typed.expr.value.data.layout === "varlen"
  ) {
    const data = typed.expr.value.data;
    const text = UTF8_DECODER.decode(
      data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0),
    );
    return { expr: constantOf(text, type, context), nullable: typed.nullable, big: false };
  }
  // A bigint parameter or an explicit CAST AS BIGINT renders bigint; an implicit
  // widening keeps the operand's rendering; nothing else does.
  if (pending?.kind === "null") return { expr: nullLiteral(type), nullable: true, big: false };
  if (pending?.kind === "text")
    return {
      expr: constantOf(pending.text, type, context),
      nullable: false,
      big: int64 && context === "explicit",
    };
  if (pending?.kind === "param") {
    // An untyped `$n` lowered before its type was deduced is UNKNOWN; coerced to any type but
    // the one deduced since, it is "inconsistent types deduced for parameter $n" (42P08), even
    // where a cast exists (PostgreSQL's variable_coerce_param_hook compares the types exactly).
    const deduced = parameters.type(pending.index);
    if (deduced !== null && (!sameBase(deduced, type) || isChar(deduced) !== isChar(type)))
      throw new PlanningError(
        "inconsistent types deduced for parameter $" + String(pending.index + 1),
        "42P08",
      );
    const fixed = parameters.fix(pending.index, type);
    const param: Typed = {
      expr: { op: "param", slot: pending.index, type: fixed },
      nullable: true,
      big: fixed.kind === "int64",
    };
    return samePhysicalType(fixed, type) ? param : coerce(param, type, context, parameters);
  }
  const from = typed.expr.type;
  if (samePhysicalType(from, type))
    // CAST AS BIGINT renders bigint even over an int8 (e.g. `count(*)::bigint`).
    return int64 && context === "explicit" && !typed.big ? { ...typed, big: true } : typed;
  // Dropping a modifier for a comparison is no cast: a VARCHAR(40) value is a text value.
  if (context === "implicit" && sameBase(from, type) && samePhysicalType(type, baseType(type)))
    return typed;
  const allowed =
    context === "explicit"
      ? explicitCastAllowed(from, type)
      : context === "assignment"
        ? canAssign(from, type)
        : canImplicitlyCast(from, type);
  if (!allowed && context === "explicit")
    throw new PlanningError(`cannot cast type ${typeName(from)} to ${typeName(type)}`, "42846");
  if (!allowed)
    throw new PlanningError(
      `${context === "assignment" ? "column is of type" : "cannot use"} ${typeName(type)} but expression is of type ${typeName(from)}`,
      "42804",
    );
  const big = int64 && (typed.big || context === "explicit");
  // Fold an integer constant into an integer, numeric or float type it fits exactly.
  const value = integerLiteralValue(typed.expr);
  if (value !== null) {
    const rawUnfolded = unfoldedScalarExpr(typed.expr);
    const keepUnfolded = (folded: ScalarExpr): ScalarExpr => {
      rememberUnfoldedExpr(
        folded,
        castTo(rawUnfolded, type, context === "assignment", context === "implicit"),
      );
      return folded;
    };
    if (
      type.kind === "int64" ||
      type.kind === "int32" ||
      (type.kind === "decimal" && type.scale === null)
    ) {
      const folded = integerLiteral(value, type);
      if (folded !== null) return { expr: keepUnfolded(folded), nullable: false, big };
    } else if (
      (type.kind === "float64" || type.kind === "float32") &&
      Number.isSafeInteger(Number(value))
    )
      return {
        expr: keepUnfolded(floatLiteral(Number(value), type)),
        nullable: false,
        big: false,
      };
  }
  // Fold a valid DATE literal coerced to TIMESTAMP/TIMESTAMPTZ (midnight UTC) so scan pushdown
  // and index range bounds see a direct timestamp literal instead of a per-row cast.
  if (
    from.kind === "date" &&
    type.kind === "timestamp" &&
    typed.expr.op === "literal" &&
    typed.expr.value.validity === null &&
    typed.expr.value.data.layout === "i32"
  ) {
    const days = typed.expr.value.data.values[0] ?? 0;
    let micros: bigint | null = null;
    if (days === DATE_POS_INFINITY) micros = TIMESTAMP_POS_INFINITY;
    else if (days === DATE_NEG_INFINITY) micros = TIMESTAMP_NEG_INFINITY;
    else if (days >= -2_451_545 && days <= 106_751_982)
      micros = BigInt(days) * BigInt(MICROS_PER_DAY);
    if (micros !== null) {
      const rawUnfolded = unfoldedScalarExpr(typed.expr);
      const folded = timestampLiteral(micros, type.zoned);
      rememberUnfoldedExpr(
        folded,
        castTo(rawUnfolded, type, context === "assignment", context === "implicit"),
      );
      return { expr: folded, nullable: false, big: false };
    }
  }
  return {
    // A constant that does not fit the column it is assigned to fails without a row too:
    // PostgreSQL folds the length and range conversions of a target list while it plans.
    expr:
      context === "assignment" && typed.expr.op === "literal" && !fitsColumn(typed.expr, type)
        ? inputCast(typed.expr, type, true)
        : castTo(typed.expr, type, context === "assignment", context === "implicit"),
    nullable: typed.nullable,
    big,
  };
}

/** Whether a NUMERIC constant surely fits the NUMERIC column it is assigned to. */
function fitsColumn(expr: ScalarExpr, type: PhysicalType): boolean {
  if (expr.op !== "literal" || type.kind !== "decimal" || expr.value.validity !== null)
    return false;
  if (expr.value.data.layout === "decimal") return plainDecimal(expr.value.data, type);
  const value = integerLiteralValue(expr);
  return value !== null && plainNumeric(value, 0, type);
}

/** A pending value with no context left: text, or the placeholder's fixed type. */
export function settle(typed: Typed, parameters: ParameterTypes): Typed {
  if (typed.pending === undefined) return typed;
  if (typed.pending.kind === "param") {
    const type = parameters.type(typed.pending.index) ?? { kind: "text" };
    return coerce(typed, type, "implicit", parameters);
  }
  return coerce(typed, { kind: "text" }, "implicit", parameters);
}

/** An operand's type as PostgreSQL's operator errors print it: `format_type_be`, without a type
 * modifier (`character varying`, `character`, `numeric`). */
export function operandName(type: PhysicalType): string {
  if (type.kind === "text" && type.fixed === true) return "character";
  if (type.kind === "text" && type.maxLength !== undefined) return "character varying";
  return sqlTypeName(baseType(type));
}

/**
 * The common type of the operands of a comparison operator (`=`, `<`, IN, IS DISTINCT FROM,
 * NULLIF, a quantified or IN subquery). Where no common type exists PostgreSQL finds no operator:
 * "operator does not exist: integer = boolean" (42883), naming the left operand and the first
 * one it cannot be compared with; `commonType`'s 42804 is for UNION and CASE result matching.
 */
export function comparisonType(
  values: readonly Typed[],
  parameters: ParameterTypes,
  operator: string,
): PhysicalType {
  const [left, ...rest] = values;
  // PostgreSQL has no comparison operator for json (jsonb has them): "operator does not exist:
  // json = json", at analysis, whatever the other operand is.
  const isJson = (value: Typed) =>
    value.pending === undefined && value.expr.type.kind === "json" && !value.expr.type.binary;
  if (left !== undefined && values.some(isJson)) {
    const right = isJson(left) ? rest[0] : rest.find(isJson);
    if (right !== undefined)
      throw new PlanningError(
        `operator does not exist: ${nameOf(left)} ${operator} ${nameOf(right)}`,
        "42883",
      );
  }
  // The array operators take two arrays of one element type (anyarray), whatever cast joins them.
  const arrays = values.filter(
    (value) => value.pending === undefined && value.expr.type.kind === "array",
  );
  const [array] = arrays;
  const other = arrays.find((value) => array !== undefined && !sameElements(array, value));
  if (array !== undefined && other !== undefined)
    throw new PlanningError(
      `operator does not exist: ${nameOf(array)} ${operator} ${nameOf(other)}`,
      "42883",
    );
  let common: PhysicalType;
  try {
    common = commonType(values, "comparison");
  } catch (error) {
    if (!(error instanceof PlanningError) || error.sqlState !== "42804") throw error;
    inconsistentParameter(values, parameters);
    if (left === undefined || left.pending !== undefined) throw error;
    for (const right of rest) {
      if (right.pending !== undefined) continue;
      try {
        commonType([left, right], "comparison");
      } catch {
        throw new PlanningError(
          `operator does not exist: ${nameOf(left)} ${operator} ${nameOf(right)}`,
          "42883",
        );
      }
    }
    // Each operand matches the left one but not each other: not an operator failure.
    throw error;
  }
  // A parameter this very comparison fixed to another type (`b IN ($1, ($1 = 1))`).
  inconsistentParameter([...values, typedAs(common)], parameters);
  // PostgreSQL has no int/numeric = float4 operator: comparing real with another numeric type
  // resolves float48/float84 (widening both operands to float64 rather than rounding to float32).
  if (
    common.kind === "float32" &&
    values.some(
      (value) =>
        value.pending === undefined &&
        value.expr.type.kind !== "float32" &&
        NUMERIC_KINDS.has(value.expr.type.kind),
    )
  ) {
    return { kind: "float64" };
  }
  // An operator takes numeric, never numeric(5,2): `n52 = g` must not cast the bigint into the
  // column's modifier (22003 where PostgreSQL compares). CHAR keeps its blank-padded type.
  return withoutNumericModifier(common);
}

function sameElements(left: Typed, right: Typed): boolean {
  const { type: a } = left.expr,
    { type: b } = right.expr;
  return a.kind === "array" && b.kind === "array" && sameBase(a.element, b.element);
}

/**
 * Refuses a key PostgreSQL has no operator for (42883): JSON (JSONB has them) can neither order rows
 * nor put equal ones together.
 */
export function requireKeyType(type: PhysicalType, what: "ordering" | "equality"): void {
  if (type.kind === "json" && !type.binary)
    throw new PlanningError(`could not identify an ${what} operator for type json`, "42883");
}

/** numeric(p, s) as numeric; any other type as it is. */
function withoutNumericModifier(type: PhysicalType): PhysicalType {
  return type.kind === "decimal" ? baseType(type) : type;
}

/** The type with typmod -1: numeric without its scale, text and CHAR without their length. */
export function withoutModifier(type: PhysicalType): PhysicalType {
  if (type.kind === "text" && type.maxLength !== undefined)
    return type.fixed === true ? { kind: "text", fixed: true } : { kind: "text" };
  return withoutNumericModifier(type);
}

/** A Typed standing for a value of `type` (for `commonType`'s checks only). */
export function typedAs(type: PhysicalType): Typed {
  return {
    expr: { op: "const", value: null, type } as unknown as ScalarExpr,
    nullable: true,
    big: false,
  };
}

/** An operand as PostgreSQL's operator error names it: an untyped literal is `unknown`. */
export function nameOf(value: Typed): string {
  if (value.pending !== undefined) return "unknown";
  return value.varchar === true ? "character varying" : operandName(value.expr.type);
}

/** The functions of the table (ir/functions.ts) that lowering calls for an operator. */
const OPERATORS: Readonly<Record<string, string>> = {
  add: "+",
  sub: "-",
  neg: "-",
  json_get: "->",
  json_get_text: "->>",
};

/** What a statement calls, as PostgreSQL's errors name it. */
export interface Callee {
  readonly kind: "function" | "operator";
  readonly name: string;
}

function calleeOf(fn: string): Callee {
  const operator = OPERATORS[fn];
  return operator === undefined
    ? { kind: "function", name: fn }
    : { kind: "operator", name: operator };
}

/** "text + integer", "- text" or "round(text, integer)": the call by its arguments' types. */
function signatureOf(
  callee: Callee,
  args: readonly Typed[],
  parameters: ParameterTypes | null,
): string {
  const names = args.map((arg) => {
    const fixed =
      arg.pending?.kind === "param" ? (parameters?.type(arg.pending.index) ?? null) : null;
    return fixed === null ? nameOf(arg) : operandName(fixed);
  });
  if (callee.kind === "function") return `${callee.name}(${names.join(", ")})`;
  return names.length === 1 ? `${callee.name} ${names.join("")}` : names.join(` ${callee.name} `);
}

/** No function or operator of the name takes arguments of these types (42883). */
export function noSuchCall(
  callee: Callee,
  args: readonly Typed[],
  parameters: ParameterTypes | null = null,
): PlanningError {
  const call = signatureOf(callee, args, parameters);
  return new PlanningError(
    callee.kind === "function"
      ? `function ${call} does not exist`
      : `operator does not exist: ${call}`,
    "42883",
  );
}

/** More than one takes them, and none is the better match (42725). */
export function ambiguousCall(
  callee: Callee,
  args: readonly Typed[],
  parameters: ParameterTypes | null = null,
): PlanningError {
  const call = signatureOf(callee, args, parameters);
  return new PlanningError(
    callee.kind === "function"
      ? `function ${call} is not unique`
      : `operator is not unique: ${call}`,
    "42725",
  );
}

/**
 * PostgreSQL deduces an untyped parameter's type at its first use; a later use in the same
 * expression that needs another type is "inconsistent types deduced for parameter $n" (42P08).
 * A parameter still pending here was fixed while this expression was lowered (an earlier
 * predicate's fix leaves it typed, and its mismatch is the operator's 42883).
 */
function inconsistentParameter(values: readonly Typed[], parameters: ParameterTypes): void {
  for (const value of values) {
    if (value.pending?.kind !== "param") continue;
    const fixed = parameters.type(value.pending.index);
    if (fixed === null) continue;
    for (const other of values) {
      if (other === value || other.pending !== undefined) continue;
      try {
        commonType([typedAs(fixed), other], "comparison");
      } catch {
        throw new PlanningError(
          "inconsistent types deduced for parameter $" + String(value.pending.index + 1),
          "42P08",
        );
      }
    }
  }
}

/**
 * An ARRAY constructor's element type (PostgreSQL's transformArrayExpr: select_common_type over
 * its items, all untyped making text): "ARRAY types integer and boolean cannot be matched"
 * (42804, PostgreSQL's type names). A parameter still unresolved when its item was lowered is
 * UNKNOWN there, whatever a later item fixes it to (`unresolved`); once the type is found, a
 * parameter fixed to a type it cannot take is "inconsistent types deduced for parameter $n"
 * (42P08). `unconvertible` lists, by item index, the items of the type's category it cannot be
 * converted from (42846, raised in item order as PostgreSQL coerces them).
 */
export function arrayElementType(
  items: readonly Typed[],
  parameters: ParameterTypes,
  unresolved: ReadonlySet<Typed> = new Set(),
): {
  readonly type: PhysicalType;
  /** The type whose name the result carries (`matchTypes`): the element in messages. */
  readonly named: PhysicalType;
  readonly unconvertible: ReadonlyMap<number, string>;
} {
  // json and jsonb never convert to each other implicitly in PostgreSQL: the running type is the
  // first one's, whatever the engine's implicit json -> jsonb would make it, and the other kind is an
  // item the type cannot be converted from.
  const firstJson = items.find(
    (item) => item.pending === undefined && item.expr.type.kind === "json",
  );
  const typed = items.map((item) =>
    unresolved.has(item)
      ? UNKNOWN
      : firstJson !== undefined && item.pending === undefined && item.expr.type.kind === "json"
        ? typedAs(firstJson.expr.type)
        : item,
  );
  const common = matchTypes(typed, "ARRAY", operandName);
  inconsistentParameter([...items, typedAs(common.type)], parameters);
  const unconvertible = new Map(common.unconvertible);
  if (firstJson !== undefined)
    items.forEach((item, index) => {
      if (
        item.pending === undefined &&
        item.expr.type.kind === "json" &&
        isJsonb(item.expr.type) !== isJsonb(firstJson.expr.type)
      )
        unconvertible.set(
          index,
          `ARRAY could not convert type ${operandName(item.expr.type)} to ${operandName(firstJson.expr.type)}`,
        );
    });
  return { type: common.type, named: common.named, unconvertible };
}

/**
 * An IN list's common type as transformAExprIn asks for it: select_common_type without a context
 * (a type of another category, or one an item cannot be converted to, is no common type rather
 * than an error: 42804 / 42846 become null), json beside jsonb never sharing one. Null when the
 * items are then compared one by one.
 */
export function listCommonType(values: readonly Typed[]): PhysicalType | null {
  const json = new Set(
    values.flatMap((value) =>
      value.pending === undefined && value.expr.type.kind === "json"
        ? [isJsonb(value.expr.type)]
        : [],
    ),
  );
  if (json.size > 1) return null;
  try {
    const common = matchTypes(values, "IN", operandName);
    // coerce_to_common_type takes the type without a modifier (typmod -1): numeric without its
    // scale, varchar(n) and char(n) without their length (`v3 IN ('abcd', 'xyz')` never cuts
    // 'abcd' to 'abc'). CHAR stays CHAR.
    return common.unconvertible.size > 0 ? null : withoutModifier(common.type);
  } catch (error) {
    if (error instanceof PlanningError && error.sqlState === "42804") return null;
    throw error;
  }
}

/** Whether a json type is jsonb. */
function isJsonb(type: PhysicalType): boolean {
  return type.kind === "json" && type.binary;
}

/** An operand the common type ignores (an untyped literal: PostgreSQL's UNKNOWN). */
const UNKNOWN: Typed = {
  expr: { op: "literal", type: { kind: "text" } } as unknown as ScalarExpr,
  nullable: true,
  big: false,
  pending: { kind: "null" },
};

/**
 * The common type of several values (PostgreSQL's UNION / CASE resolution): pending values
 * adopt it; all pending is text. Throws 42804 when two types cannot be matched, and 42846 when a
 * value of the type's category cannot be converted to it (`matchTypes`).
 */
export function commonType(
  values: readonly Typed[],
  what: string,
  name: (type: PhysicalType) => string = operandName,
): PhysicalType {
  const common = matchTypes(values, what, name);
  const [first] = [...common.unconvertible.entries()].sort(([a], [b]) => a - b);
  if (first !== undefined) throw new PlanningError(first[1], "42846");
  return common.type;
}

/**
 * An implicit cast a common type may use: the engine's json -> jsonb cast is not one (PostgreSQL casts
 * json to jsonb only in an assignment or explicitly), so json beside jsonb is one category neither
 * converts to (42846, "COALESCE could not convert type jsonb to json").
 */
function resultCast(from: PhysicalType, to: PhysicalType): boolean {
  if (from.kind === "json" && to.kind === "json" && from.binary !== to.binary) return false;
  return canImplicitlyCast(from, to);
}

/**
 * PostgreSQL's select_common_type. A value of another category is 42804 ("types integer and
 * boolean cannot be matched"; the running type keeps the first name of a type it widens without
 * a modifier). One of the same category neither side converts to implicitly keeps the running
 * type; it is unconvertible to the result (coerce_to_common_type's "could not convert type time
 * without time zone to date", 42846), listed by index. Comparisons resolve an operator instead
 * and are not bound by categories.
 */
function matchTypes(
  values: readonly Typed[],
  what: string,
  name: (type: PhysicalType) => string,
): {
  readonly type: PhysicalType;
  readonly named: PhysicalType;
  readonly unconvertible: ReadonlyMap<number, string>;
} {
  let candidate: PhysicalType | null = null;
  let named: PhysicalType | null = null;
  let candidateName = "";
  let hasPending = false;
  let hasTypmodMismatch = false;
  const sameCategory: Array<{ index: number; type: PhysicalType }> = [];
  for (const [index, value] of values.entries()) {
    // An untyped literal, NULL or `$n` is UNKNOWN: a parameter is pending only when it was lowered
    // before its type was deduced, and PostgreSQL ignores it there even if a later item deduced it
    // (its coercion to the result is then 42P08, `coerce`).
    if (value.pending !== undefined) {
      hasPending = true;
      continue;
    }
    const type = value.expr.type;
    if (candidate === null) {
      candidate = named = type;
      candidateName = name(type);
      continue;
    }
    if (samePhysicalType(candidate, type)) continue;
    hasTypmodMismatch = true;
    if (sameBase(candidate, type)) {
      // Without the modifier, under the first one's name (character varying beside character).
      candidate = withoutModifier(candidate);
      continue;
    }
    // PostgreSQL (select_common_type: UNION, CASE, ARRAY, an IN list): types of different
    // categories never match, whatever implicit cast joins them (time and interval). An
    // operator's resolution may cross them (`time = interval` finds interval's `=`).
    const was = categoryOfType(candidate),
      now = categoryOfType(type);
    const comparison = what === "comparison";
    if (!comparison && was !== null && now !== null && was !== now)
      throw new PlanningError(
        `${what} types ${candidateName} and ${name(type)} cannot be matched`,
        "42804",
      );
    const up = resultCast(candidate, type);
    const down = resultCast(type, candidate);
    if (up && !down) {
      candidate = named = type;
      candidateName = name(type);
    } else if (!down) {
      if (!comparison && was !== null && was === now) {
        sameCategory.push({ index, type });
        continue;
      }
      throw new PlanningError(
        `${what} types ${candidateName} and ${name(type)} cannot be matched`,
        "42804",
      );
    }
  }
  const baseResult = candidate ?? { kind: "text" };
  const type =
    what !== "comparison" && (hasPending || hasTypmodMismatch)
      ? withoutModifier(baseResult)
      : baseResult;
  const context = what === "CASE" ? "CASE/WHEN" : what;
  const unconvertible = new Map<number, string>();
  for (const item of sameCategory)
    if (!resultCast(item.type, type))
      unconvertible.set(
        item.index,
        `${context} could not convert type ${name(item.type)} to ${candidateName}`,
      );
  return { type, named: named ?? type, unconvertible };
}

export interface Resolved {
  readonly fn: string;
  /** The overload's argument types, one per argument (variadic expanded). */
  readonly args: readonly PhysicalType[];
  readonly result: PhysicalType;
}

function argSql(value: Typed, parameters: ParameterTypes): SqlType | "unknown" | null {
  if (value.pending !== undefined) {
    if (value.pending.kind !== "param") return "unknown";
    const fixed = parameters.type(value.pending.index);
    return fixed === null ? "unknown" : sqlTypeOf(fixed);
  }
  return sqlTypeOf(value.expr.type);
}

function expand(overload: Overload, arity: number): ReadonlyArray<SqlType | "T" | "any"> | null {
  if (overload.variadic === true) {
    if (arity < overload.args.length) return null;
    const last = overload.args.at(-1) ?? "T";
    return [
      ...overload.args,
      ...Array<SqlType | "T" | "any">(arity - overload.args.length).fill(last),
    ];
  }
  return overload.args.length === arity ? overload.args : null;
}

/** A physical type's PostgreSQL type category (`categoryOf`; json, jsonb and uuid are U, every
 * enum E), or null. */
function categoryOfType(type: PhysicalType): string | null {
  // Every enum type is category E: two of them share it, and neither converts to the other.
  if (type.kind === "enum") return "E";
  const sql = sqlTypeOf(type);
  if (sql === null) return null;
  return sql === "json" || sql === "jsonb" || sql === "uuid" ? "U" : categoryOf(sql);
}

/** PostgreSQL's type categories (`pg_type.typcategory`) of the table's types. */
function categoryOf(type: SqlType): string {
  switch (type) {
    case "int2":
    case "int4":
    case "int8":
    case "float4":
    case "float8":
    case "numeric":
      return "N";
    case "text":
      return "S";
    case "date":
    case "time":
    case "timestamp":
    case "timestamptz":
      return "D";
    case "interval":
      return "T";
    case "bool":
      return "B";
    default:
      return type;
  }
}

interface Candidate {
  readonly overload: Overload;
  readonly params: readonly SqlType[];
}

/**
 * Chooses the overload of `fn` for `args` by PostgreSQL's func_select_candidate over the table's
 * types (typeconv-func.html): an exact match; for a binary call with one unknown argument, the
 * overload taking the known type twice; else among the candidates reachable by implicit casts,
 * the most exact matches, then the most preferred types where a cast is needed, then for each
 * unknown argument the string category if a candidate accepts it, else the one category every
 * candidate accepts; finally, when every known argument has one type, the candidate taking that
 * type at the unknown positions. Throws 42883 when nothing fits and 42725 when more than one
 * candidate is left (`'1' + '2'`, as PostgreSQL), and names `callee` in both.
 */
export function resolveFunction(
  fn: string,
  args: readonly Typed[],
  parameters: ParameterTypes,
  callee: Callee = calleeOf(fn),
): Resolved {
  const overloads = FUNCTIONS[fn];
  if (overloads === undefined) throw noSuchCall(callee, args, parameters);
  const array = overloads.find((o) => o.arrayArgument !== undefined);
  if (array?.arrayArgument !== undefined && args.length === 2) {
    const at = array.arrayArgument,
      value = args[at];
    if (!value) throw new PlanningError("Missing array operand", "42883");
    const type = settle(value, parameters).expr.type;
    if (type.kind !== "array") throw new PlanningError(`${fn} requires an array`, "42883");
    const scalar = args[1 - at];
    if (!scalar) throw new PlanningError("Missing array element", "42883");
    // anycompatiblearray binds base element types, not a stored NUMERIC/VARCHAR
    // typmod. Appending must not round or truncate the new scalar to that modifier.
    const member: Typed = {
      expr: { op: "column", index: 0, type: baseType(type.element) },
      nullable: true,
      big: false,
    };
    const element = baseType(commonType([member, scalar], fn));
    if (!sameBase(element, type.element))
      throw unsupported("function", "array element promotion requires an array cast");
    return {
      fn,
      args: at === 0 ? [type, element] : [element, type],
      result: { kind: "array", element },
    };
  }
  const kinds = args.map((arg) => argSql(arg, parameters));
  const expanded = overloads.flatMap((overload) => {
    const params = expand(overload, args.length);
    return params === null ? [] : [{ overload, params }];
  });
  const heterogeneous = expanded.find(
    ({ params }) =>
      params.includes("any") && params.every((param, i) => param === "any" || kinds[i] === param),
  );
  if (heterogeneous !== undefined) {
    if (heterogeneous.overload.unknown === "error" && kinds.includes("unknown"))
      throw new PlanningError(
        "could not determine polymorphic type because input has type unknown",
        "42804",
      );
    const types = args.map((arg, i) =>
      heterogeneous.params[i] === "any"
        ? settle(arg, parameters).expr.type
        : physicalTypeOfSql(heterogeneous.params[i] as SqlType),
    );
    const binary = (
      heterogeneous.overload.jsonResult === "values"
        ? types.filter((_, i) => i % 2 === 1)
        : heterogeneous.overload.jsonResult === "arguments"
          ? types
          : []
    ).some((type) => type.kind === "json" && type.binary);
    return {
      fn,
      args: types,
      result: binary
        ? { kind: "json", binary: true }
        : physicalTypeOfSql(heterogeneous.overload.result as SqlType),
    };
  }
  // A type-variable overload (coalesce, greatest…) takes the arguments' common type. A
  // zero-argument overload is an ordinary exact match.
  const generic = expanded.find(
    ({ params }) => params.length > 0 && params.every((param) => param === "T"),
  );
  if (generic !== undefined) {
    // PostgreSQL names the construct in upper case ("COALESCE types integer and boolean …").
    const type = commonType(args, fn.toUpperCase());
    // GREATEST and LEAST compare their arguments: json has no comparison (PostgreSQL, at
    // analysis: "could not identify a comparison function for type json", 42883).
    if ((fn === "greatest" || fn === "least") && type.kind === "json" && !type.binary)
      throw new PlanningError("could not identify a comparison function for type json", "42883");
    return { fn, args: args.map(() => type), result: type };
  }
  if (kinds.includes(null)) throw noSuchCall(callee, args, parameters);
  const candidates: Candidate[] = expanded.flatMap(({ overload, params }) =>
    params.includes("T") || params.includes("any")
      ? []
      : [{ overload, params: params as readonly SqlType[] }],
  );
  const resolved = (chosen: Candidate): Resolved => ({
    fn,
    args: chosen.params.map((param) => physicalTypeOfSql(param)),
    result: physicalTypeOfSql(chosen.overload.result as SqlType),
  });
  const exact = candidates.find((candidate) =>
    candidate.params.every((param, index) => kinds[index] === param),
  );
  if (exact !== undefined) return resolved(exact);
  const known = kinds.filter((kind): kind is SqlType => kind !== "unknown" && kind !== null);
  if (args.length === 2 && known.length === 1) {
    const twice = candidates.find((candidate) =>
      candidate.params.every((param) => param === known[0]),
    );
    if (twice !== undefined) return resolved(twice);
  }
  let viable = candidates.filter((candidate) =>
    candidate.params.every((param, index) => {
      const kind = kinds[index];
      return (
        kind === "unknown" ||
        kind === param ||
        (kind !== null && kind !== undefined && (IMPLICIT_CASTS[kind] ?? []).includes(param))
      );
    }),
  );
  if (viable.length === 0) throw noSuchCall(callee, args, parameters);
  const keepMost = (score: (candidate: Candidate) => number): void => {
    const best = Math.max(...viable.map(score));
    viable = viable.filter((candidate) => score(candidate) === best);
  };
  keepMost((candidate) => candidate.params.filter((param, index) => kinds[index] === param).length);
  keepMost(
    (candidate) =>
      candidate.params.filter(
        (param, index) => kinds[index] !== param && PREFERRED_TYPES.has(param),
      ).length,
  );
  for (const [index, kind] of kinds.entries()) {
    if (kind !== "unknown" || viable.length <= 1) continue;
    const categories = new Set(
      viable.map((candidate) => categoryOf(candidate.params[index] ?? "text")),
    );
    const chosen = categories.has("S")
      ? "S"
      : categories.size === 1
        ? [...categories][0]
        : undefined;
    if (chosen === undefined) break;
    viable = viable.filter((candidate) => categoryOf(candidate.params[index] ?? "text") === chosen);
    const preferred = viable.filter((candidate) =>
      PREFERRED_TYPES.has(candidate.params[index] ?? "text"),
    );
    if (preferred.length > 0) viable = preferred;
  }
  if (viable.length > 1 && known.length > 0 && known.every((kind) => kind === known[0])) {
    const same = viable.filter((candidate) =>
      candidate.params.every((param, index) => kinds[index] !== "unknown" || param === known[0]),
    );
    if (same.length === 1) viable = same;
  }
  const [only] = viable;
  if (only === undefined || viable.length > 1) throw ambiguousCall(callee, args, parameters);
  return resolved(only);
}
