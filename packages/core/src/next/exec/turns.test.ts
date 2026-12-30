/**
 * The reservation of operators that read their inputs in turn (exec/turns.ts).
 *
 * Law (exec/turns.ts): inputs that an operator reads one after the other never hold memory at the
 * same time, all others may. So a plan needs the most that any set of operators open together
 * holds, no less and no more, and with that much every operator finds its share when it opens.
 *
 * The oracle does not use the rule for a join and its sides: it lists every set of operators that
 * can be open together, one input of each operator that reads in turn, and adds up their bytes.
 *
 * Limits: the shares alone. That a plan runs with them is operator-minimum-pglite.test.ts, and that
 * the operators of a turn are gone when it ends, `QueryRuntime.inTurn`.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach, TURNS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { Rel } from "../ir/ir.js";
import { Governor } from "../memory/governor.js";
import { ReservedGrant } from "./admission.js";
import { TurnPool, Turns } from "./turns.js";

const reach = createReach("operators in turn", TURNS_REACH);
afterAll(() => {
  reach.assertReached();
});

interface Node {
  readonly id: number;
  readonly inTurn: boolean;
  readonly inputs: readonly Node[];
  readonly bytes: number;
}

/** A plan of up to 14 operators. Four of them at most read in turn, so that the oracle can list. */
function generated(random: () => number): Node {
  const under = (n: number) => Math.floor(random() * n);
  let left = 2 + under(13),
    turns = 1 + under(4),
    ids = 0;
  const node = (depth: number): Node => {
    left--;
    const id = ids++;
    const inputs: Node[] = [];
    for (let wanted = depth > 5 ? 0 : under(4); wanted > 0 && left > 0; wanted--)
      inputs.push(node(depth + 1));
    const inTurn = inputs.length > 1 && turns > 0 && random() < 0.7;
    if (inTurn) turns--;
    return { id, inTurn, inputs, bytes: under(5) === 0 ? 0 : 1 + under(1000) };
  };
  return node(0);
}
const relOf = ({ id, inputs }: Node): Rel =>
  ({ op: "setop", id, output: [], inputs: inputs.map(relOf) }) as unknown as Rel;
const all = (node: Node): Node[] => [node, ...node.inputs.flatMap(all)];

/** Every set of operators that can be open together. */
function openTogether(node: Node): Node[][] {
  const below = node.inputs.map(openTogether);
  const choices = node.inTurn
    ? below.flat()
    : below.reduce<Node[][]>(
        (sets, input) => sets.flatMap((set) => input.map((other) => [...set, ...other])),
        [[]],
      );
  return choices.map((set) => [node, ...set]);
}
const sum = (nodes: readonly Node[]) => nodes.reduce((bytes, node) => bytes + node.bytes, 0);
/** The most that is open together, of the operators whose turn is not `over`. */
const most = (node: Node, over: ReadonlySet<number> = new Set()) =>
  Math.max(...openTogether(node).map((set) => sum(set.filter(({ id }) => !over.has(id)))));

const turnsOf = (root: Node): Turns | null =>
  Turns.of(relOf(root), new Set(all(root).flatMap((n) => (n.inTurn ? [n.id] : []))), []);
const byNode = (turns: Turns, root: Node): Float64Array => {
  const bytes = new Float64Array(turns.size);
  for (const { id, bytes: own } of all(root)) bytes[turns.nodeOf(id)] = own;
  return bytes;
};

describe("operators that read their inputs in turn", () => {
  for (const seed of seedsFor("next-exec-turns", [0x7031, 0x7032, 0x7033]))
    it(`reserve what those open together hold, seed ${String(seed)}`, async () => {
      const random = mulberry32(seed);
      for (let round = 0; round < 300; round++) {
        const root = generated(random);
        const turns = turnsOf(root);
        expect(turns === null).toBe(all(root).every((node) => !node.inTurn));
        if (turns === null) continue;
        reach.beginHistory();
        const bytes = byNode(turns, root);
        const peak = most(root);
        expect(turns.peak(bytes)).toBe(peak);
        if (peak < sum(all(root))) reach.reach("less than the operators' sum");

        const governor = new Governor(8 << 20);
        const grant = await governor.admit({
          label: "operators",
          minimumBytes: peak,
          spillable: false,
        });
        const pool = new TurnPool(governor, turns, grant, bytes);
        /** The plan stops here: a failure, a cancelled statement, or a reader with enough rows. */
        let stop = random() < 0.3 ? 1 + Math.floor(random() * all(root).length) : Infinity;
        const held = new Map<number, ReservedGrant>();
        const over = new Set<number>();
        const run = (node: Node): boolean => {
          if (--stop === 0) return false;
          // An operator may have no buffers, and one may close before its turn ends.
          const own = pool.take(turns.nodeOf(node.id), `operator ${String(node.id)}`, node.bytes);
          const share = new ReservedGrant(
            own,
            pool.take(0, "growth", 0),
            node.bytes,
            null,
            false,
            undefined,
            true,
          );
          expect(share.allocate(node.bytes)).toBe(true);
          pool.opened(turns.nodeOf(node.id), share);
          held.set(node.id, share);
          for (const input of node.inputs) {
            if (!run(input)) return false;
            if (!node.inTurn) continue;
            for (const { id, bytes: used } of all(input)) held.get(id)?.free(used);
            pool.end(turns.nodeOf(input.id));
            for (const { id } of all(input)) {
              held.delete(id);
              over.add(id);
            }
            expect(governor.usedBytes).toBe(most(root, over));
            reach.reach("a turn ended");
            if (governor.usedBytes < peak) reach.reach("memory went back before the plan ended");
          }
          return true;
        };
        if (!run(root)) reach.reach("stopped in the middle");
        expect(governor.usedBytes).toBeLessThanOrEqual(peak);
        for (const [id, share] of held)
          share.free(all(root).find((node) => node.id === id)?.bytes ?? 0);
        pool.close();
        expect(governor.usedBytes).toBe(0);
      }
    });
});

it("an operator of a recursion keeps its share between levels, so its inputs count together", () => {
  const leaf = (id: number) => ({ op: "scan", id, output: [] });
  const union = { op: "setop", id: 3, output: [], inputs: [leaf(4), leaf(5)] };
  const plan = {
    op: "recursive",
    id: 1,
    output: [],
    base: leaf(2),
    step: union,
  } as unknown as Rel;
  const root = {
    op: "setop",
    id: 0,
    output: [],
    inputs: [plan, leaf(6)],
  } as unknown as Rel;
  const turns = Turns.of(root, new Set([0, 3]), []);
  if (turns === null) throw new Error("The plan reads in turn");
  expect(turns.has(3)).toBe(false);
  const bytes = new Float64Array(turns.size);
  for (const [id, own] of [
    [2, 10],
    [4, 100],
    [5, 1000],
    [6, 500],
  ] as const)
    bytes[turns.nodeOf(id)] = (bytes[turns.nodeOf(id)] ?? 0) + own;
  expect(turns.peak(bytes)).toBe(1110);
});

it("a share of no operator lasts as long as the plan", () => {
  const leaf = (id: number) => ({ op: "scan", id, output: [] });
  const root = { op: "setop", id: 1, output: [], inputs: [leaf(2), leaf(3)] } as unknown as Rel;
  const turns = Turns.of(root, new Set([1]), [{ rel: { id: 90 }, owner: 3 }]);
  expect(turns?.nodeOf(90)).toBe(turns?.nodeOf(3));
  expect(turns?.nodeOf(91)).toBe(0);
  expect(Turns.of(root, new Set(), [])).toBeNull();
});
