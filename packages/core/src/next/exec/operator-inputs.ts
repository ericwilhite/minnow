/**
 * The widest row that can reach each operator of a plan: its own sources' and aggregates', not the
 * plan's. An operator reserves room for a step over its widest row, so without this every join of
 * a wide plan paid for the one wide table, or the one JSON document, that only some of them see.
 */
import type { Rel } from "../ir/ir.js";
import { childrenOf } from "./recursive.js";
import type { ExpressionEnvelope, OperatorInputs } from "./run.js";

export interface PlanInputs {
  /** The operator whose rows are read along with those of `rel`'s own inputs. */
  lookup(rel: Rel): Rel | undefined;
  /** `ReadBound.progress` of the sources `rel` itself reads; null when it reads none. */
  progress(rel: Rel): number | null;
  /** Whether `rel` builds JSON documents, each of which may hold the values of several columns. */
  buildsJson(rel: Rel): boolean;
  /** The envelope of rows that hold such documents, over rows of `progress`. */
  documents(progress: number): number;
  /** Whether `rel` is a projection that widens its rows (exec/expansion.ts). */
  widens(rel: Rel): boolean;
  /** The step of such a row, over rows of `progress`. */
  widened(progress: number): number;
  /** What `rel` makes, when it is an aggregate that restores its rows. */
  expressions(rel: Rel): ExpressionEnvelope | null;
  /** Whether `rel` can make a value wider than those it reads. */
  makes(rel: Rel): boolean;
}

interface Reach {
  readonly progress: number;
  readonly json: boolean;
  readonly wide: boolean;
  readonly expressions: ExpressionEnvelope | null;
  readonly stored: boolean;
  /** False when some rows come from outside the operator's own inputs. */
  readonly known: boolean;
}
const NOTHING: Reach = {
  progress: 0,
  json: false,
  wide: false,
  expressions: null,
  stored: true,
  known: true,
};

const widest = (
  a: ExpressionEnvelope | null,
  b: ExpressionEnvelope | null,
): ExpressionEnvelope | null =>
  a === null || b === null
    ? (a ?? b)
    : {
        bytes: Math.max(a.bytes, b.bytes),
        multiplicity: Math.max(a.multiplicity, b.multiplicity),
        sourceMultiplicity: Math.max(a.sourceMultiplicity, b.sourceMultiplicity),
      };

/** The operator `id` and every operator of the plan that its rows can reach. */
export function operatorsOver(root: Rel, id: number): Set<number> {
  const over = new Set<number>();
  const reaches = (rel: Rel): boolean => {
    let found = rel.id === id;
    for (const child of childrenOf(rel)) found = reaches(child) || found;
    if (found) over.add(rel.id);
    return found;
  };
  reaches(root);
  return over;
}

/**
 * The inputs of every operator under `root` whose rows all come from what is under it. The others
 * have no entry: a recursion's operators read each other's rows, an `apply`'s inner side reads
 * its outer row, and a CTE's rows come from another plan.
 */
export function operatorInputs(root: Rel, plan: PlanInputs): Map<number, OperatorInputs> {
  const out = new Map<number, OperatorInputs>();
  const reach = (rel: Rel, enclosed: boolean): Reach => {
    const together = rel.op === "recursive" || rel.op === "apply";
    let { progress, json, wide, expressions, stored, known } = NOTHING;
    const add = (under: Reach): void => {
      progress = Math.max(progress, under.progress);
      json ||= under.json;
      wide ||= under.wide;
      expressions = widest(expressions, under.expressions);
      stored &&= under.stored;
      known &&= under.known;
    };
    for (const child of childrenOf(rel)) add(reach(child, enclosed || together));
    const lookup = plan.lookup(rel);
    if (lookup !== undefined) add(reach(lookup, enclosed || together));
    progress = Math.max(progress, plan.progress(rel) ?? 0);
    json ||= plan.buildsJson(rel);
    wide ||= plan.widens(rel);
    expressions = widest(expressions, plan.expressions(rel));
    stored &&= !json && !wide;
    const makes = plan.makes(rel);
    known &&= !together && rel.op !== "workTableScan" && rel.op !== "cteScan";
    if (known && !enclosed)
      out.set(rel.id, {
        progress: json ? plan.documents(progress) : progress,
        expressions,
        expanded: wide ? plan.widened(progress) : 0,
        stored: stored && !makes,
      });
    // A condition or a join key is dropped where it is computed: the rows go on as they came.
    if (rel.op !== "filter" && rel.op !== "join") stored &&= !makes;
    return { progress, json, wide, expressions, stored, known };
  };
  reach(root, false);
  return out;
}
