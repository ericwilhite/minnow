/**
 * Set operations over many queries (`a UNION ALL b UNION ALL c …`). PostgreSQL applies them from
 * left to right; as nested operations the plan would be as deep as the chain is long. A run of one
 * operation has the same rows in a flat plan:
 *
 * - UNION ALL: one operation over every arm. UNION: the same, then its duplicates are removed once.
 * - EXCEPT: `a EXCEPT b EXCEPT c` is `a EXCEPT (b UNION ALL c)`, with ALL as without.
 * - INTERSECT: associative, so a balanced tree. The rows come from its first arm, as before.
 */
import type { OutputColumn, Rel } from "../ir/ir.js";

type SetOp = Extract<Rel, { op: "setOp" }>;

export class SetChain {
  readonly #nextId: () => number;
  /** The result of the last step, which the fields below describe. */
  #result: Rel | undefined;
  #kind: SetOp["kind"] | undefined;
  #all = false;
  /** UNION: every arm. EXCEPT: the arms after the first. */
  #arms: Rel[] = [];
  #first: Rel | undefined;
  /** INTERSECT: trees of falling sizes, each a power of two. */
  #trees: Array<{ readonly rel: Rel; readonly arms: number }> = [];

  constructor(nextId: () => number) {
    this.#nextId = nextId;
  }

  /**
   * `left kind [ALL] right`. `finish` makes the rows of a UNION distinct where that takes more than
   * the operation itself.
   */
  apply(
    kind: SetOp["kind"],
    all: boolean,
    left: Rel,
    right: Rel,
    output: readonly OutputColumn[],
    finish?: (arms: Rel) => Rel,
  ): Rel {
    const continues = this.#result === left && this.#kind === kind;
    const operation = (every: boolean, inputs: readonly Rel[], of = kind): Rel => ({
      op: "setOp",
      id: this.#nextId(),
      kind: of,
      all: every,
      inputs,
      output,
    });
    let result: Rel;
    if (kind === "union") {
      // The duplicates of a UNION before this one go with this one's own.
      if (continues && (this.#all || !all)) this.#arms.push(right);
      else this.#arms = [left, right];
      if (all) result = operation(true, this.#arms);
      else if (finish !== undefined) result = finish(operation(true, this.#arms));
      else if (this.#arms.length === 2) result = operation(false, this.#arms);
      else result = operation(false, [operation(true, this.#arms.slice(0, -1)), right]);
    } else if (kind === "except") {
      if (continues && this.#all === all && this.#first !== undefined) this.#arms.push(right);
      else [this.#first, this.#arms] = [left, [right]];
      result = operation(all, [
        this.#first,
        this.#arms.length === 1 ? right : operation(true, this.#arms, "union"),
      ]);
    } else {
      if (!continues || this.#all !== all) this.#trees = [{ rel: left, arms: 1 }];
      this.#trees.push({ rel: right, arms: 1 });
      for (;;) {
        const [before, last] = this.#trees.slice(-2);
        if (before === undefined || before.arms !== last?.arms) break;
        this.#trees.splice(-2, 2, {
          rel: operation(all, [before.rel, last.rel]),
          arms: before.arms + last.arms,
        });
      }
      result = this.#trees
        .map(({ rel }) => rel)
        .reduceRight((after, before) => operation(all, [before, after]));
    }
    this.#result = result;
    this.#kind = kind;
    this.#all = all;
    return result;
  }
}
