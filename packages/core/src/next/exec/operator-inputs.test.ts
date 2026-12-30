import { expect, it } from "vitest";
import type { Rel } from "../ir/ir.js";
import { operatorInputs, type PlanInputs } from "./operator-inputs.js";

/** Only what the walk reads: each operator's id, kind and inputs. */
const rel = (op: string, id: number, inputs: object = {}): Rel =>
  ({ op, id, output: [], ...inputs }) as unknown as Rel;
const scan = (id: number): Rel => rel("scan", id);
const join = (id: number, left: Rel, right: Rel): Rel => rel("join", id, { left, right });

/** Scans hold rows of `widths`; `json` builds documents of three columns, `wide` doubles its rows. */
const plan = (widths: Record<number, number>, over: Partial<PlanInputs> = {}): PlanInputs => ({
  lookup: () => undefined,
  progress: (of) => widths[of.id] ?? null,
  buildsJson: () => false,
  documents: (progress) => 3 * progress,
  widens: () => false,
  widened: (progress) => 2 * progress,
  expressions: () => null,
  makes: () => false,
  ...over,
});
const widthOf = (root: Rel, inputs: PlanInputs, id: number) =>
  operatorInputs(root, inputs).get(id)?.progress;

it("an operator's row is the widest of what is under it, not of the plan", () => {
  const small = join(3, scan(1), scan(2));
  const root = join(5, small, scan(4));
  const inputs = plan({ 1: 10, 2: 20, 4: 900 });
  expect(widthOf(root, inputs, 3)).toBe(20);
  expect(widthOf(root, inputs, 5)).toBe(900);
});

it("documents and widened rows count from the operator that makes them upward", () => {
  const json = rel("project", 3, { input: scan(1) });
  const root = join(4, json, scan(2));
  const inputs = plan(
    { 1: 10, 2: 20 },
    { buildsJson: (of) => of.id === 3, widens: (of) => of.id === 3 },
  );
  const found = operatorInputs(root, inputs);
  expect(found.get(1)).toMatchObject({ progress: 10, expanded: 0 });
  expect(found.get(2)).toMatchObject({ progress: 20, expanded: 0 });
  expect(found.get(3)).toMatchObject({ progress: 30, expanded: 20 });
  expect(found.get(4)).toMatchObject({ progress: 60, expanded: 40 });
});

it("an aggregate's rows reach only the operators over it", () => {
  const made = { bytes: 7, multiplicity: 2, sourceMultiplicity: 2 };
  const aggregate = rel("aggregate", 2, { input: scan(1) });
  const root = join(4, aggregate, scan(3));
  const found = operatorInputs(
    root,
    plan({ 1: 10, 3: 20 }, { expressions: (of) => (of.id === 2 ? made : null) }),
  );
  expect(found.get(3)?.expressions).toBeNull();
  expect(found.get(4)?.expressions).toEqual(made);
});

it("values are stored ones up to the operator that makes others", () => {
  const made = rel("project", 2, { input: scan(1) });
  const found = operatorInputs(
    join(4, made, scan(3)),
    plan({ 1: 10, 3: 20 }, { makes: (of) => of.id === 2 }),
  );
  expect([1, 2, 3, 4].map((id) => found.get(id)?.stored)).toEqual([true, false, true, false]);
});

it("a value that a condition or a join key makes stays where it is made", () => {
  const filter = rel("filter", 2, { input: scan(1) }),
    keyed = join(4, filter, scan(3));
  const found = operatorInputs(
    join(6, keyed, scan(5)),
    plan({ 1: 10, 3: 20, 5: 30 }, { makes: (of) => of.id === 2 || of.id === 4 }),
  );
  expect([2, 4, 6].map((id) => found.get(id)?.stored)).toEqual([false, false, true]);
});

it("a lookup's rows are those of the operator that reads them", () => {
  const found = widthOf(
    join(3, scan(1), scan(2)),
    plan({ 1: 10, 2: 20, 9: 500 }, { lookup: (of) => (of.id === 3 ? scan(9) : undefined) }),
    3,
  );
  expect(found).toBe(500);
});

it("rows from outside an operator's own inputs leave it to the plan's widest", () => {
  const cte = rel("cteScan", 1);
  const root = join(3, cte, scan(2));
  const found = operatorInputs(root, plan({ 2: 20 }));
  expect([...found.keys()]).toEqual([2]);
});
