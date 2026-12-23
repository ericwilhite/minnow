/**
 * Long chains of one level of operators (`a + b - c …`, `a || b …`), which the parser hands on as
 * one flat call (engine/query.ts, OPERATOR_CHAIN). As nested calls they would be as deep as they
 * are long, and every pass over an expression takes a stack frame for each level.
 */
import { LEFT_FOLD, LEFT_FOLD_FUNCTIONS } from "../ir/functions.js";
import type { ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { textLiteral } from "./literals.js";

type Call = Extract<ScalarExpr, { op: "call" }>;

/** Types whose values have one size: a fold keeps two buffers of them, however long it is. */
const FIXED: ReadonlySet<PhysicalType["kind"]> = new Set([
  "int32",
  "int64",
  "float32",
  "float64",
  "decimal",
  "date",
  "time",
  "timestamp",
  "interval",
] as const);

const asStep = (expr: ScalarExpr): Call | undefined =>
  expr.op === "call" &&
  expr.args.length === 2 &&
  LEFT_FOLD_FUNCTIONS.has(expr.fn) &&
  FIXED.has(expr.type.kind)
    ? expr
    : undefined;

const asTextcat = (expr: ScalarExpr): Call | undefined =>
  expr.op === "call" && expr.fn === "textcat" && expr.args.length === 2 ? expr : undefined;

/**
 * Builds the value of a chain step by step. `shallow` returns the same value with the steps so far
 * folded, and is called every few steps, so the expression never grows deep.
 *
 * A fold is one node for as long as steps are added to it, so a chain is not copied again for each
 * of them. Its arguments are complete once it is closed: when another fold starts, or by `finish`.
 */
export class ChainFolder {
  /** The fold being built, and its arguments. */
  #value: ScalarExpr | undefined;
  #args: ScalarExpr[] = [];
  /** The steps of a `left_fold`. */
  #ops: string[] = [];
  /** The parts of a concatenation. */
  #parts: ScalarExpr[] = [];

  shallow(expr: ScalarExpr): ScalarExpr {
    if (asTextcat(expr) !== undefined) return this.#concatenation(expr);
    if (asStep(expr) === undefined) return expr;
    const { below, calls } = this.#spine(expr, (part) =>
      samePhysicalType(part.type, expr.type) ? asStep(part) : undefined,
    );
    if (below !== this.#value || !samePhysicalType(below.type, expr.type)) {
      this.#open(LEFT_FOLD, expr.type);
      this.#args.push(textLiteral(""), below);
    }
    for (const { fn, right } of calls) {
      this.#ops.push(fn);
      this.#args.push(right);
    }
    return this.#value ?? expr;
  }

  /** The value of the whole chain. Nothing is added after it. */
  finish(expr: ScalarExpr): ScalarExpr {
    const value = this.shallow(expr);
    this.#close();
    return value;
  }

  /** Text concatenation is associative, and NULL wherever a part is: a balanced tree is equal. */
  #concatenation(expr: ScalarExpr): ScalarExpr {
    const { below, calls } = this.#spine(expr, asTextcat);
    if (below !== this.#value) {
      this.#open("textcat", expr.type);
      this.#parts.push(below);
    }
    for (const { right } of calls) this.#parts.push(right);
    return this.#value ?? expr;
  }

  #open(fn: string, type: PhysicalType): void {
    this.#close();
    this.#args = [];
    this.#value = { op: "call", fn, args: this.#args, type };
  }

  #close(): void {
    const value = this.#value;
    if (value === undefined) return;
    if (this.#ops.length > 0) this.#args[0] = textLiteral(this.#ops.join(","));
    else {
      const [parts, half] = [this.#parts, (this.#parts.length + 1) >> 1];
      this.#args.push(
        balanced(parts, 0, half, value.type),
        balanced(parts, half, parts.length, value.type),
      );
    }
    this.#ops = [];
    this.#parts = [];
    this.#value = undefined;
  }

  /** The calls on the left spine of `expr`, first to last, down to the fold being built. */
  #spine(
    expr: ScalarExpr,
    asCall: (part: ScalarExpr) => Call | undefined,
  ): { below: ScalarExpr; calls: Array<{ readonly fn: string; readonly right: ScalarExpr }> } {
    const calls: Array<{ readonly fn: string; readonly right: ScalarExpr }> = [];
    let below = expr;
    while (below !== this.#value) {
      const call = asCall(below);
      const left = call?.args[0];
      const right = call?.args[1];
      if (call === undefined || left === undefined || right === undefined) break;
      calls.push({ fn: call.fn, right });
      below = left;
    }
    return { below, calls: calls.reverse() };
  }
}

/** The concatenation of `parts` from `start` to before `end`. */
function balanced(
  parts: readonly ScalarExpr[],
  start: number,
  end: number,
  type: PhysicalType,
): ScalarExpr {
  const only = parts[start];
  if (only === undefined || end <= start) throw new TypeError("A concatenation needs a part");
  if (end === start + 1) return only;
  const middle = (start + end + 1) >> 1;
  return {
    op: "call",
    fn: "textcat",
    args: [balanced(parts, start, middle, type), balanced(parts, middle, end, type)],
    type,
  };
}
