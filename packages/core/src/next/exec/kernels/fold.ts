/**
 * `a + b - c …` over many terms (`LEFT_FOLD`, ir/functions.ts): one loop instead of one kernel
 * inside the other, so a long chain neither nests calls nor holds a buffer for each term. The
 * steps run from left to right, each with the kernel the operator has alone, so rounding and
 * overflow are those of the chain as written.
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector } from "../../vector/vector.js";
import type { Compiled } from "./vectors.js";

/** An operand whose vector the loop sets before a step reads it. */
class Operand implements Compiled {
  vector: Vector | undefined;
  constructor(readonly type: PhysicalType) {}
  evaluate(): Vector {
    if (this.vector === undefined) throw new TypeError("A fold step has no operand");
    return this.vector;
  }
}

interface Step {
  readonly left: Operand;
  readonly right: Operand;
  readonly kernel: Compiled;
}

const sameLayout = (type: PhysicalType): string => JSON.stringify(type);

/** `first`, then each of `ops` with the next of `rest`; every step returns `type`. */
export function compileFold(
  type: PhysicalType,
  ops: readonly string[],
  first: Compiled,
  rest: readonly Compiled[],
  bind: (op: string, left: Compiled, right: Compiled) => Compiled,
): Compiled {
  // A step reads the buffer of the step before it, so two instances of a kernel take turns.
  const instances = new Map<string, Step>();
  const steps = rest.map((right, index): Step => {
    const op = ops[index] ?? "";
    const left = index === 0 ? first.type : type;
    const key = [op, sameLayout(left), sameLayout(right.type), index % 2].join("|");
    let step = instances.get(key);
    if (step === undefined) {
      const operands = { left: new Operand(left), right: new Operand(right.type) };
      step = { ...operands, kernel: bind(op, operands.left, operands.right) };
      instances.set(key, step);
    }
    return step;
  });
  return {
    type,
    evaluate(batch: Batch, rows: Selection | null): Vector {
      let value = first.evaluate(batch, rows);
      for (const [index, step] of steps.entries()) {
        step.left.vector = value;
        step.right.vector = rest[index]?.evaluate(batch, rows);
        value = step.kernel.evaluate(batch, rows);
      }
      return value;
    },
  };
}
