/**
 * Literal auto-parameterization for the owner's plan cache. `SELECT … WHERE id = 42` and
 * `… = 43` should share one plan, as `… = $1` does. Two steps:
 *
 * 1. `parameterize(text)` scans the text (no parse) and lifts each integer or plain string
 *    literal that is the whole right operand of `=` into a trailing placeholder, `$k` after the
 *    statement's own. The cache key is the rewritten text plus each lifted literal's class:
 *    integers by their signed value (int4, safe int8, wide int8), or text. Both signed minima
 *    belong to their PostgreSQL integer types. Texts
 *    that differ only in those values share a key; `42` never shares one with `5000000000` or
 *    `'42'`.
 * 2. `lowerParameterized` first types each lifted literal as lowering types it alone (the same
 *    front end, not a parallel rule) and refuses unless that is the class's slot type: int4,
 *    int8 or text. Past 2^53 that holds only once the front end types those literals int8.
 *    It then lowers the rewritten text with the slots fixed to those types and checks each use
 *    of a lifted slot in the IR. A slot may be only an operand of `=` against the same type, or
 *    a key of an index lookup or range, directly or through a widening integer cast. There a
 *    slot is equivalent to the literal for every value of its class: the comparison is the
 *    same, and no decision of lowering read the value (equality estimates use distinct counts,
 *    never the constant). Any other use (a cast, a function argument, an ordinal, a LIMIT, a
 *    range bound costed from the value), or a lowering failure, refuses.
 *
 * The result is a `ParameterizedPlan` or a `NotParameterizable` marker for the key, never a raw
 * plan, and a plan binds only a text of its own key (`bindParameterized`). The owner caches the
 * result under the key; for a marker it lowers each text itself and caches that plan under the
 * text, never under the key (Lowerer.lowerParameterized states the rule).
 *
 * Not lifted: decimal and float literals, typed literals (`DATE '…'`, `'…'::int`, `E'…'`),
 * assignments (`SET a = 5`), and literals anywhere but directly after `=`. Statements other than SELECT, WITH, INSERT, UPDATE and
 * DELETE are left alone.
 */
import type { OrderedPage, Rel, ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import type { LoweredStatement } from "./lowerer.js";
import { NUL } from "../../engine/minted-names.js";

/** A statement with its liftable literals moved into trailing placeholders. */
export interface ParameterizedText {
  /** The plan-cache key: the same for texts that differ only in lifted literal values. */
  readonly key: string;
  /** The rewritten text, lifted literals as `$k`. */
  readonly text: string;
  /** How many `$n` placeholders the statement itself has; lifted slots follow them. */
  readonly placeholders: number;
  /** The lifted literals' values, bound after the statement's own parameters. */
  readonly values: ReadonlyArray<number | bigint | string>;
  /**
   * The lifted slots' candidate types, one per magnitude class (int4; int8 past int4; int8 past
   * 2^53; text). lowerParameterized keeps a slot only if lowering gives the literal itself
   * exactly this type, else the family is not parameterizable.
   */
  readonly types: readonly PhysicalType[];
  /** The lifted literals as written (with a unary minus), to type them as lowering does. */
  readonly literals: readonly string[];
  /** Indices within `values` lifted from DML assignment/VALUES positions (verified against IR). */
  readonly dmlSlots?: readonly number[];
}

/**
 * A plan for every text with this key (Lowerer.lowerParameterized): bind its values with
 * `bindParameterized`. Only lowerParameterized makes one, so a cache keyed by `key` can only
 * hold plans whose literals are slots.
 */
export interface ParameterizedPlan {
  readonly kind: "parameterized";
  readonly key: string;
  readonly statement: LoweredStatement;
}

/**
 * The family `key` names cannot share a plan: every text with this key is lowered from its own
 * text (and cached under that text, never under `key`). Cache this marker under `key`.
 */
export interface NotParameterizable {
  readonly kind: "notParameterizable";
  readonly key: string;
}

/**
 * The parameters to run `plan` for `parameterized` with: the client's, then the lifted values.
 * Throws unless `parameterized` has the plan's key, so a plan never runs another family's text.
 */
export function bindParameterized(
  plan: ParameterizedPlan,
  parameterized: ParameterizedText,
  clientParameters: readonly unknown[],
): unknown[] {
  if (plan.key !== parameterized.key)
    throw new TypeError("a parameterized plan bound for another statement family");
  return [...clientParameters, ...parameterized.values];
}

const INT4: PhysicalType = { kind: "int32", bits: 32 };
const INT8: PhysicalType = { kind: "int64" };
const TEXT: PhysicalType = { kind: "text" };
const INT4_MIN = -2147483648n;
const INT4_MAX = 2147483647n;
const SAFE_MAX = 9007199254740991n;
const INT8_MIN = -9223372036854775808n;
const INT8_MAX = 9223372036854775807n;

/** Statements whose `=` operands are expressions (not DDL options or SET values). */
const LEADING = new Set(["SELECT", "WITH", "INSERT", "UPDATE", "DELETE"]);
/** Keywords directly preceding a boolean condition; `<literal> = <literal>` there never lifts. */
const CONDITION_BEFORE = new Set(["WHERE", "AND", "OR", "HAVING", "ON", "WHEN", "NOT"]);
/** Words that may follow a lifted literal: it is then the whole operand. */
const AFTER = new Set([
  "AND",
  "OR",
  "ORDER",
  "GROUP",
  "LIMIT",
  "OFFSET",
  "FETCH",
  "RETURNING",
  "UNION",
  "INTERSECT",
  "EXCEPT",
  "WINDOW",
  "HAVING",
  "THEN",
  "ELSE",
  "END",
  "WHEN",
  "FOR",
  "AS",
  "FROM",
  "WHERE",
  "ON",
  "JOIN",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "CROSS",
  "NATURAL",
]);

type Token =
  | { readonly kind: "word"; readonly text: string; readonly start: number; readonly end: number }
  | { readonly kind: "integer"; readonly start: number; readonly end: number }
  | { readonly kind: "string"; readonly start: number; readonly end: number }
  | { readonly kind: "other"; readonly text: string; readonly start: number; readonly end: number }
  | {
      readonly kind: "placeholder";
      readonly index: number;
      readonly start: number;
      readonly end: number;
    };

const isDigit = (code: number) => code >= 48 && code <= 57;
const isWordStart = (code: number) =>
  (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || code === 95 || code > 127;
const isWord = (code: number) => isWordStart(code) || isDigit(code) || code === 36;

/**
 * The text's significant tokens, or null when the scanner meets something it does not model
 * (an unterminated string or comment): the statement is then left as written.
 */
function scan(text: string): Token[] | null {
  const tokens: Token[] = [];
  let index = 0;
  const length = text.length;
  while (index < length) {
    const code = text.charCodeAt(index);
    if (code === 32 || code === 9 || code === 10 || code === 13 || code === 12) {
      index += 1;
      continue;
    }
    const start = index;
    // A line comment ends at a line feed or a carriage return, as PostgreSQL's scanner ends it.
    if (code === 45 && text.charCodeAt(index + 1) === 45) {
      index += 2;
      while (index < length && text.charCodeAt(index) !== 10 && text.charCodeAt(index) !== 13)
        index += 1;
      continue;
    }
    if (code === 47 && text.charCodeAt(index + 1) === 42) {
      // Block comments nest in PostgreSQL.
      let depth = 0;
      while (index < length) {
        if (text.charCodeAt(index) === 47 && text.charCodeAt(index + 1) === 42) {
          depth += 1;
          index += 2;
        } else if (text.charCodeAt(index) === 42 && text.charCodeAt(index + 1) === 47) {
          depth -= 1;
          index += 2;
          if (depth === 0) break;
        } else index += 1;
      }
      if (depth !== 0) return null;
      continue;
    }
    if (code === 39) {
      index += 1;
      for (;;) {
        if (index >= length) return null;
        if (text.charCodeAt(index) === 39) {
          if (text.charCodeAt(index + 1) === 39) index += 2;
          else break;
        } else index += 1;
      }
      index += 1;
      tokens.push({ kind: "string", start, end: index });
      continue;
    }
    if (code === 34) {
      index += 1;
      for (;;) {
        if (index >= length) return null;
        if (text.charCodeAt(index) === 34) {
          if (text.charCodeAt(index + 1) === 34) index += 2;
          else break;
        } else index += 1;
      }
      index += 1;
      tokens.push({ kind: "word", text: "\u0000quoted", start, end: index });
      continue;
    }
    if (code === 36) {
      if (isDigit(text.charCodeAt(index + 1))) {
        index += 1;
        while (index < length && isDigit(text.charCodeAt(index))) index += 1;
        tokens.push({
          kind: "placeholder",
          index: Number(text.slice(start + 1, index)),
          start,
          end: index,
        });
        continue;
      }
      // A dollar-quoted string: $tag$ … $tag$.
      let close = index + 1;
      while (close < length && isWord(text.charCodeAt(close)) && text.charCodeAt(close) !== 36)
        close += 1;
      if (text.charCodeAt(close) !== 36) return null;
      const tag = text.slice(index, close + 1);
      const end = text.indexOf(tag, close + 1);
      if (end === -1) return null;
      index = end + tag.length;
      tokens.push({ kind: "other", text: "$$", start, end: index });
      continue;
    }
    if (isDigit(code) || (code === 46 && isDigit(text.charCodeAt(index + 1)))) {
      while (index < length && isDigit(text.charCodeAt(index))) index += 1;
      const digitsEnd = index;
      // A numeric literal runs on through its fraction, exponent and any letters (`1.5`, `1e5`,
      // `0x1F`); only plain digits are an integer literal.
      while (index < length && (isWord(text.charCodeAt(index)) || text.charCodeAt(index) === 46))
        index += 1;
      tokens.push(
        digitsEnd > start && index === digitsEnd
          ? { kind: "integer", start, end: index }
          : { kind: "other", text: "number", start, end: index },
      );
      continue;
    }
    if (isWordStart(code)) {
      while (index < length && isWord(text.charCodeAt(index))) index += 1;
      tokens.push({
        kind: "word",
        text: text.slice(start, index).toUpperCase(),
        start,
        end: index,
      });
      continue;
    }
    // Operators: a run of operator characters is one token (`=`, `<=`, `::`, `=>`).
    const OPERATOR = "+-*/<>=~!@#%^&|`?:";
    if (OPERATOR.includes(text[index] ?? "")) {
      while (index < length && OPERATOR.includes(text[index] ?? "")) index += 1;
      tokens.push({ kind: "other", text: text.slice(start, index), start, end: index });
      continue;
    }
    index += 1;
    tokens.push({ kind: "other", text: text.slice(start, index), start, end: index });
  }
  return tokens;
}

/**
 * `text` with its liftable literals as trailing placeholders (see the module comment), or null
 * when nothing is liftable.
 */
export function parameterize(text: string, dmlValues = false): ParameterizedText | null {
  if (text.includes(NUL)) return null;
  if (!text.includes("=")) {
    if (!dmlValues) return null;
    let i = 0;
    while (i < text.length && text.charCodeAt(i) <= 32) i += 1;
    if ((text.charCodeAt(i) | 32) !== 105) return null;
  }
  const tokens = scan(text);
  if (tokens === null) return null;
  const [first] = tokens;
  if (first?.kind !== "word" || !LEADING.has(first.text)) return null;
  // A prefixed string (`E'…'`, `B'…'`) may use escapes this scan does not model. `U&'…'` passes
  // (its `&` is a token of its own), but a string after `&` is never lifted, so it stays as written.
  for (const [index, token] of tokens.entries()) {
    const before = tokens[index - 1];
    if (token.kind === "string" && before?.kind === "word" && before.end === token.start)
      return null;
  }
  let placeholders = 0;
  for (const token of tokens)
    if (token.kind === "placeholder") placeholders = Math.max(placeholders, token.index);
  const lifted: Array<{
    start: number;
    end: number;
    value: number | bigint | string;
    type: PhysicalType;
    spelling: string;
    family: string;
  }> = [];
  const dmlSlots: number[] = [];
  let assigning = false;
  let inValues = false;
  let valuesDepth = 0;
  for (let index = 1; index < tokens.length; index += 1) {
    const token = tokens[index];
    if (token === undefined) break;
    if (token.kind === "word") {
      if (token.text === "SET") assigning = true;
      else if (token.text === "WHERE" || token.text === "FROM" || token.text === "RETURNING")
        assigning = false;
      if (dmlValues && first.text === "INSERT") {
        if (token.text === "VALUES") {
          inValues = true;
          valuesDepth = 0;
        } else if (inValues && valuesDepth === 0) {
          inValues = false;
        }
      }
    } else if (inValues && token.kind === "other") {
      if (token.text === "(") valuesDepth += 1;
      else if (token.text === ")") valuesDepth -= 1;
    }
    if (token.kind !== "integer" && token.kind !== "string") continue;
    if (assigning && (!dmlValues || first.text !== "UPDATE")) continue;
    let operator = tokens[index - 1];
    let negative = false;
    if (
      token.kind === "integer" &&
      operator?.kind === "other" &&
      operator.text === "-" &&
      operator.end === token.start
    ) {
      negative = true;
      operator = tokens[index - 2];
    }
    const inValTuple = inValues && valuesDepth === 1;
    if (inValTuple) {
      if (operator?.kind !== "other" || (operator.text !== "(" && operator.text !== ",")) continue;
    } else if (operator?.kind !== "other" || operator.text !== "=") {
      continue;
    }
    // A constant-only condition like `WHERE 1 = 1` is always rejected by `liftedSlotsAreEquivalent`
    // because the other operand has no runtime input. Skipping it here avoids lowering the whole
    // query twice (once for the doomed template, once for the raw fallback) and keeps sibling
    // liftable equalities (e.g. `WHERE 1 = 1 AND id = 42`) parameterizable.
    if (!inValTuple && !assigning) {
      const eqIndex = negative ? index - 2 : index - 1;
      const lhs = tokens[eqIndex - 1];
      if (
        lhs !== undefined &&
        (lhs.kind === "integer" ||
          lhs.kind === "string" ||
          (lhs.kind === "word" &&
            (lhs.text === "TRUE" || lhs.text === "FALSE" || lhs.text === "NULL")))
      ) {
        let beforeIdx = eqIndex - 2;
        const minus = tokens[beforeIdx];
        if (
          lhs.kind === "integer" &&
          minus?.kind === "other" &&
          minus.text === "-" &&
          minus.end === lhs.start
        ) {
          beforeIdx -= 1;
        }
        for (;;) {
          const paren = tokens[beforeIdx];
          if (paren?.kind !== "other" || paren.text !== "(") break;
          beforeIdx -= 1;
        }
        const before = tokens[beforeIdx];
        if (before?.kind === "word" && CONDITION_BEFORE.has(before.text)) continue;
      }
    }
    const after = tokens[index + 1];
    const ends = inValTuple
      ? after?.kind === "other" && (after.text === "," || after.text === ")")
      : after === undefined ||
        (after.kind === "other" &&
          (after.text === ")" || after.text === ";" || after.text === ",")) ||
        (after.kind === "word" && AFTER.has(after.text));
    if (!ends) continue;
    const start = negative ? (tokens[index - 1]?.start ?? token.start) : token.start;
    let value: number | bigint | string;
    let type: PhysicalType;
    let family: string;
    if (token.kind === "integer") {
      const digits = BigInt(text.slice(token.start, token.end));
      const signed = negative ? -digits : digits;
      if (signed >= INT4_MIN && signed <= INT4_MAX) {
        value = Number(signed);
        type = INT4;
        family = "i";
      } else if (digits <= SAFE_MAX) {
        value = signed;
        type = INT8;
        family = "l";
      } else if (signed >= INT8_MIN && signed <= INT8_MAX) {
        value = signed;
        type = INT8;
        family = "L";
      } else {
        continue;
      }
    } else {
      value = text.slice(token.start + 1, token.end - 1).replaceAll("''", "'");
      type = TEXT;
      family = "s";
    }
    if (assigning || inValTuple) dmlSlots.push(lifted.length);
    lifted.push({
      start,
      end: token.end,
      value,
      type,
      spelling: text.slice(start, token.end),
      family,
    });
  }
  if (lifted.length === 0) return null;
  let rewritten = "";
  let classes = "";
  let cursor = 0;
  for (const [position, literal] of lifted.entries()) {
    rewritten += `${text.slice(cursor, literal.start)}$${String(placeholders + position + 1)}`;
    classes += literal.family;
    cursor = literal.end;
  }
  rewritten += text.slice(cursor);
  return {
    key: `${dmlSlots.length > 0 ? "d\u0000" : ""}${rewritten}\u0000${classes}`,
    text: rewritten,
    placeholders,
    values: lifted.map((literal) => literal.value),
    types: lifted.map((literal) => literal.type),
    literals: lifted.map((literal) => literal.spelling),
    ...(dmlSlots.length === 0 ? {} : { dmlSlots }),
  };
}

/**
 * Whether every use of a slot in `lifted` is one where a slot is equivalent to the literal it
 * replaced (see the module comment): an operand of `=` against the same type, or a key of an
 * index lookup or range, either directly or through a widening integer cast.
 */
export function liftedSlotsAreEquivalent(
  plan: {
    readonly root: Rel;
    readonly initPlans: ReadonlyArray<{ readonly plan: Rel }>;
    readonly ctePlans?: ReadonlyArray<{ readonly plan: Rel }>;
    readonly ftsParameters?: ReadonlyArray<{ readonly source: number; readonly slot: number }>;
  },
  lifted: ReadonlySet<number>,
  dmlSlots?: ReadonlySet<number>,
): boolean {
  // Literal FTS queries validate during lowering; lifting one would postpone that error.
  // Private text copies are real parameter dependencies even though only their destination
  // slot appears in the expression tree. Keep literal FTS statements in their own family.
  if (plan.ftsParameters?.some((mapping) => lifted.has(mapping.source))) return false;
  const widening = (expr: ScalarExpr): boolean =>
    expr.op === "cast" &&
    expr.input.type.kind === "int32" &&
    (expr.type.kind === "int64" ||
      (expr.type.kind === "int32" && expr.type.bits >= expr.input.type.bits));
  const matches = (expr: ScalarExpr, wantDml: boolean): boolean =>
    (expr.op === "param" &&
      lifted.has(expr.slot) &&
      (dmlSlots?.has(expr.slot) === true) === wantDml) ||
    (widening(expr) && expr.op === "cast" && matches(expr.input, wantDml));
  /** `expr` is a lifted slot, possibly under widening casts. */
  const liftedOperand = (expr: ScalarExpr): boolean => matches(expr, false);
  /** Whether `expr` reads a row column or a client (non-lifted) parameter, so it cannot fold to a
   * plan-time constant. */
  const exprHasRuntimeInput = (expr: ScalarExpr): boolean => {
    switch (expr.op) {
      case "column":
        return true;
      case "param":
        return !lifted.has(expr.slot);
      case "literal":
        return false;
      case "cast":
        return exprHasRuntimeInput(expr.input);
      case "not":
      case "isNull":
        return exprHasRuntimeInput(expr.arg);
      case "compare":
      case "distinctFrom":
        return exprHasRuntimeInput(expr.left) || exprHasRuntimeInput(expr.right);
      case "and":
      case "or":
      case "call":
        return expr.args.some(exprHasRuntimeInput);
      case "case":
        return (
          expr.branches.some((b) => exprHasRuntimeInput(b.when) || exprHasRuntimeInput(b.then)) ||
          (expr.otherwise !== null && exprHasRuntimeInput(expr.otherwise))
        );
      case "like":
        return exprHasRuntimeInput(expr.arg) || exprHasRuntimeInput(expr.pattern);
      default:
        return true;
    }
  };
  let safe = true;
  // Walks every value of the plan; `allowed` marks expressions already judged as permitted uses.
  const allowed = new Set<object>();
  const stableScalarKey = (expr: ScalarExpr): string =>
    JSON.stringify(expr, (_k, value: unknown) =>
      typeof value === "bigint" ? `${value.toString()}n` : value,
    );
  const permit = (expr: ScalarExpr) => {
    allowed.add(expr);
    if (expr.op === "cast") permit(expr.input);
  };
  if (dmlSlots !== undefined && dmlSlots.size > 0) {
    const root = plan.root;
    if (root.op !== "modify" || root.onConflict !== null) return false;
    const inp = root.input;
    const src =
      root.kind === "insert" && inp.op === "project" && inp.exprs.every((e) => e.op === "column")
        ? inp.input
        : inp;
    const lists =
      root.kind === "insert" && src.op === "values"
        ? src.rows
        : root.kind === "update" && inp.op === "project"
          ? [inp.exprs]
          : [];
    for (const list of lists) for (const expr of list) if (matches(expr, true)) permit(expr);
  }
  const visit = (value: unknown, inCondition = true): void => {
    if (!safe || value === null || typeof value !== "object") return;
    if (Array.isArray(value)) {
      for (const item of value) visit(item, inCondition);
      return;
    }
    const node = value as Record<string, unknown>;
    if (node.op === "or") {
      // Same-column `x = $a OR x = $b` can collapse to a single equality when all values match
      // (affecting predicate cost ordering), so do not share one plan across distinct values.
      const orNode = node as unknown as Extract<ScalarExpr, { op: "or" }>;
      const flat: ScalarExpr[] = [];
      const flattenOr = (e: ScalarExpr): void => {
        if (e.op === "or") {
          for (const arg of e.args) flattenOr(arg);
        } else {
          flat.push(e);
        }
      };
      flattenOr(orNode);
      const seenTargets = new Set<string>();
      for (const branch of flat) {
        if (branch.op !== "compare" || branch.cmp !== "=") continue;
        const target = liftedOperand(branch.left)
          ? branch.right
          : liftedOperand(branch.right)
            ? branch.left
            : null;
        if (target === null || liftedOperand(target)) continue;
        const key = stableScalarKey(target);
        if (seenTargets.has(key)) {
          safe = false;
          return;
        }
        seenTargets.add(key);
      }
    }
    if (node.op === "compare") {
      const compare = node as unknown as Extract<ScalarExpr, { op: "compare" }>;
      for (const [side, other] of [
        [compare.left, compare.right],
        [compare.right, compare.left],
      ] as const)
        if (
          compare.cmp === "=" &&
          liftedOperand(side) &&
          !liftedOperand(other) &&
          (!inCondition || exprHasRuntimeInput(other)) &&
          sameBase(side.type, other.type)
        )
          permit(side);
    }
    if (node.op === "keyLookup") {
      for (const tuple of (node as unknown as Extract<Rel, { op: "keyLookup" }>).keys)
        for (const key of tuple) if (liftedOperand(key)) permit(key);
    }
    if (node.op === "indexRange" || ("indexId" in node && "width" in node)) {
      const range = node as unknown as Pick<OrderedPage, "lower" | "upper">;
      // Only the equality prefix, the same key in both bounds: a range bound appears in one
      // bound alone, and its value is costed (it moves the estimate).
      const lower = range.lower?.keys ?? [];
      const upper = range.upper?.keys ?? [];
      for (const [index, key] of lower.entries()) {
        const twin = upper[index];
        if (
          liftedOperand(key) &&
          twin !== undefined &&
          stableScalarKey(twin) === stableScalarKey(key)
        ) {
          permit(key);
          permit(twin);
        }
      }
    }
    if (node.op === "param" && lifted.has(node.slot as number) && !allowed.has(node)) {
      safe = false;
      return;
    }
    if (node.op === "cast" && !allowed.has(node) && liftedOperand(node as ScalarExpr)) {
      safe = false;
      return;
    }
    // A Bound ({ kind: "param" }) of LIMIT / OFFSET.
    if (node.kind === "param" && lifted.has(node.slot as number)) {
      safe = false;
      return;
    }
    // Only top-level scalar equalities directly inside `project.exprs` (e.g. `SELECT 1 = 1 AS a`)
    // are outside filter/boolean-condition contexts; everywhere else (`scan.filter`,
    // `filter.predicate`, `join.residual`, `and`/`or`/`case`, nested `compare`) a constant
    // equality controls plan-time short-circuiting and requires a runtime input on `other`.
    for (const [key, child] of Object.entries(node)) {
      visit(child, !(node.op === "project" && key === "exprs"));
    }
  };
  visit(plan.root);
  for (const { plan: inner } of [...plan.initPlans, ...(plan.ctePlans ?? [])]) visit(inner);
  return safe;
}

function sameBase(a: PhysicalType, b: PhysicalType): boolean {
  if (a.kind !== b.kind) return false;
  if (a.kind === "int32" && b.kind === "int32") return a.bits === b.bits;
  return true;
}
