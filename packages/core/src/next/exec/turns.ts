/**
 * Which operators of a plan can hold buffers at the same time.
 *
 * A join reads its build side to the end before it opens its probe side, and a set operation reads
 * one input after the other. So the operators under one of these inputs are gone when those under
 * the next one start, and they can use the same memory:
 *
 *     need(join)          = its own + max(need(build side), need(probe side))
 *     need(set operation) = its own + max(need(input) of every input)
 *     need(any other)     = its own + the sum of its inputs
 *
 * A plan reserves that much in one grant (`TurnPool`), and an operator takes its share of the grant
 * when it opens. What an input still holds when it ends is closed there (`QueryRuntime.inTurn`),
 * so the rule holds by construction: nothing under it can outlive its turn.
 *
 * The operators of a recursive query run once per level and keep their shares between levels, so
 * all of them count together.
 */
import type { Rel } from "../ir/ir.js";
import type { Governor, Grant } from "../memory/governor.js";
import type { ReservedGrant } from "./admission.js";
import { childrenOf } from "./recursive.js";

/** The operators of one plan, each with the inputs it reads in turn. */
export class Turns {
  /** Parent of each operator, in an order where parents come first. */
  readonly #parent: number[] = [];
  /** The operator after the last one below each. */
  readonly #end: number[] = [];
  readonly #inTurn: boolean[] = [];
  readonly #ids = new Set<number>();
  readonly #nodes = new Map<number, number>();

  private constructor(readonly plan: Rel) {}

  /**
   * The turns of `plan`, or null when no operator has any. `inTurn` names the operators that read
   * one input at a time; `owners` gives the operator of the plan that each extra share belongs to.
   */
  static of(
    plan: Rel,
    inTurn: ReadonlySet<number>,
    owners: Iterable<{ readonly rel: { readonly id: number }; readonly owner: number }>,
  ): Turns | null {
    if (inTurn.size === 0) return null;
    const turns = new Turns(plan);
    turns.#visit(plan, 0, inTurn, false);
    for (const { rel, owner } of owners) {
      const node = turns.#nodes.get(owner);
      if (node !== undefined) turns.#nodes.set(rel.id, node);
    }
    return turns.#ids.size > 0 ? turns : null;
  }

  #visit(rel: Rel, parent: number, inTurn: ReadonlySet<number>, together: boolean): void {
    let node = parent;
    if (!together) {
      node = this.#parent.length;
      this.#parent.push(parent);
      this.#inTurn.push(inTurn.has(rel.id));
      if (inTurn.has(rel.id)) this.#ids.add(rel.id);
      this.#end.push(0);
    }
    this.#nodes.set(rel.id, node);
    for (const input of childrenOf(rel))
      this.#visit(input, node, inTurn, together || rel.op === "recursive");
    if (!together) this.#end[node] = this.#parent.length;
  }

  get size(): number {
    return this.#parent.length;
  }
  /** Whether operator `id` of the plan reads its inputs in turn. */
  has(id: number): boolean {
    return this.#ids.has(id);
  }
  /** The operator with the share `id`. A share of no operator lasts as long as the plan. */
  nodeOf(id: number): number {
    return this.#nodes.get(id) ?? 0;
  }
  /** Whether `node` is `input` or below it. */
  isUnder(node: number, input: number): boolean {
    return node >= input && node < (this.#end[input] ?? 0);
  }

  /** The most that operators holding `bytes` each, by node, hold at once. */
  peak(bytes: Float64Array): number {
    const below = new Float64Array(this.size);
    for (let node = this.size - 1; node > 0; node--) {
      const need = (bytes[node] ?? 0) + (below[node] ?? 0),
        parent = this.#parent[node] ?? 0,
        other = below[parent] ?? 0;
      below[parent] = this.#inTurn[parent] === true ? Math.max(other, need) : other + need;
    }
    return (bytes[0] ?? 0) + (below[0] ?? 0);
  }
}

/** The reservation of a plan's operators, which they take their shares of as they open. */
export class TurnPool {
  #open: Array<{ readonly node: number; readonly share: ReservedGrant }> = [];
  #taken: Array<{ readonly node: number; readonly grant: Grant }> = [];

  constructor(
    readonly governor: Governor,
    readonly turns: Turns,
    readonly grant: Grant,
    /** What the operators hold or may still take, by node. */
    readonly bytes: Float64Array,
  ) {}

  take(node: number, label: string, bytes: number): Grant {
    const grant = this.governor.carve(this.grant, label, true, bytes);
    if (grant === null)
      throw new Error(`${label} needs ${String(bytes)} bytes that another operator holds`);
    this.#taken.push({ node, grant });
    return grant;
  }
  opened(node: number, share: ReservedGrant): void {
    this.#open.push({ node, share });
  }

  /** The operators under `input` ended: what no later one needs goes back to the governor. */
  end(input: number): void {
    const { turns, bytes, grant } = this;
    this.#open = this.#open.filter(({ node, share }) => {
      if (!turns.isUnder(node, input)) return true;
      share.close();
      return false;
    });
    for (let node = input; turns.isUnder(node, input); node++) bytes[node] = 0;
    this.#taken = this.#taken.filter((part) => part.grant.held > 0);
    let held = 0;
    for (const part of this.#taken) held += part.grant.held;
    const unused = grant.held + held - turns.peak(bytes);
    if (unused > 0) grant.release(Math.min(unused, grant.held));
  }

  close(): void {
    for (const { share } of this.#open) share.close();
    this.#open = [];
    this.grant.close();
  }
}
