/**
 * How the foreign-key actions of a DELETE may run (transaction.ts `#actions`).
 *
 * PostgreSQL runs them row by row: for each deleted parent row its foreign keys in the order they
 * were made, and then, in turn, what those actions' own writes call for. Writing the children
 * of many parent rows together is much faster, and ends the same unless one action changes what
 * another one finds. Which of the two it is follows from the definitions alone, so it is asked once
 * per catalog.
 */
import type { ForeignKeyDef, TableDef } from "../access/catalog.js";
import type { Catalog } from "./catalog.js";

export interface DeletePlan {
  /** An action may change what another one finds: only PostgreSQL's order gives its rows. */
  readonly ordered: boolean;
  /** An action writes: a RESTRICT or NO ACTION only asks. */
  readonly writes: boolean;
  /** How many rules could refuse the statement: with two, which one does depends on the order. */
  readonly refusals: number;
  /** The keys that refuse, or whose action leads to one that does (where not `ordered`). */
  readonly refusing: ReadonlySet<number>;
  /** There are such keys, and each only asks about the rows the statement itself deleted. */
  readonly asksFirst: boolean;
}

/** What one foreign key does to its table when a parent row left or a parent key changed. */
interface Step {
  readonly key: ForeignKeyDef;
  readonly child: TableDef;
  readonly does: "asks" | "deletes" | "assigns";
  /** The columns it writes, with the generated ones, which any assignment may move. */
  readonly assigned: ReadonlySet<number>;
  /** The steps its writes call for. */
  next: readonly Step[];
}

/** How statements ran their actions since a test last asked. */
export const deleteOrderWork = {
  together: 0,
  ordered: 0,
  again: 0,
  other: 0,
  askOnlyBatched: 0,
  batchedWrites: 0,
  inChunkFiltered: 0,
  barriers: 0,
  chunkShrunk: 0,
};

const plans = new WeakMap<Catalog, Map<string, DeletePlan>>();

/** The plan of a statement that deleted rows of `parents`. */
export function deletePlan(catalog: Catalog, parents: Iterable<number>): DeletePlan {
  let known = plans.get(catalog);
  if (known === undefined) plans.set(catalog, (known = new Map<string, DeletePlan>()));
  const ids = [...parents].sort((a, b) => a - b);
  const name = ids.join(",");
  let plan = known.get(name);
  if (plan === undefined) known.set(name, (plan = planOf(catalog, ids)));
  return plan;
}

/** The enforced foreign keys that reference `parentId`, in the order they were made. */
export function keysOfParent(
  catalog: Catalog,
  parentId: number,
): ReadonlyArray<{ readonly child: TableDef; readonly fk: ForeignKeyDef }> {
  return catalog.tables
    .flatMap((child) => child.foreignKeys.map((fk) => ({ child, fk })))
    .filter(({ fk }) => fk.enforced && fk.parentTableId === parentId && fk.supportIndexId !== null)
    .sort((a, b) => a.fk.id - b.fk.id);
}

function planOf(catalog: Catalog, parents: readonly number[]): DeletePlan {
  const steps = new Map<string, Step>();
  const reach = (key: ForeignKeyDef, child: TableDef, does: Step["does"]): Step => {
    const name = `${String(key.id)}:${does}`;
    const known = steps.get(name);
    if (known !== undefined) return known;
    const step: Step = {
      key,
      child,
      does,
      assigned: does === "assigns" ? assignedBy(child, key) : NOTHING,
      next: [],
    };
    // Before what follows from it: foreign keys may form a cycle.
    steps.set(name, step);
    if (does === "deletes") step.next = removed(child.id);
    else if (does === "assigns") step.next = rekeyed(child, step.assigned);
    return step;
  };
  const removed = (tableId: number): Step[] =>
    keysOfParent(catalog, tableId).map(({ child, fk }) =>
      reach(
        fk,
        child,
        fk.onDelete === "cascade"
          ? "deletes"
          : fk.onDelete === "restrict" || fk.onDelete === "noAction"
            ? "asks"
            : "assigns",
      ),
    );
  const rekeyed = (parent: TableDef, assigned: ReadonlySet<number>): Step[] =>
    keysOfParent(catalog, parent.id)
      .filter(({ fk }) =>
        parent.indexes
          .find((index) => index.id === fk.parentIndexId)
          ?.columnIds.some((id) => assigned.has(id)),
      )
      .map(({ child, fk }) =>
        reach(
          fk,
          child,
          fk.onUpdate === "restrict" || fk.onUpdate === "noAction" ? "asks" : "assigns",
        ),
      );
  for (const parent of parents) removed(parent);

  const all = [...steps.values()];
  const refusing = new Set(all.filter((step) => refusalsOf(step) > 0));
  for (let size = -1; size !== refusing.size;) {
    size = refusing.size;
    for (const step of all) if (step.next.some((next) => refusing.has(next))) refusing.add(step);
  }
  return {
    ordered: all.some((step) => all.some((other) => step !== other && meets(step, other))),
    writes: all.some(({ does }) => does !== "asks"),
    refusals: all.reduce((sum, step) => sum + refusalsOf(step), 0),
    refusing: new Set([...refusing].map(({ key }) => key.id)),
    asksFirst: refusing.size > 0 && [...refusing].every(({ does }) => does === "asks"),
  };
}

const NOTHING: ReadonlySet<number> = new Set();

function assignedBy(child: TableDef, key: ForeignKeyDef): ReadonlySet<number> {
  const generated = child.columns.filter(({ generatedSql }) => generatedSql !== null);
  return new Set([...key.columnIds, ...generated.map(({ id }) => id)]);
}

/**
 * Whether an ON DELETE SET NULL action on `child` may be batched across a chunk of parent rows
 * without risking a mid-chunk refusal or changing what another foreign key on `child` finds:
 * - none of its assigned columns (nor any generated column) is NOT NULL or checked by a CHECK;
 * - no UNIQUE index of `child` holds a generated column (which could map NULL to a constant);
 * - no other foreign key in `siblingKeys` on `child` reads any assigned column.
 */
export function canBatchSetNull(
  child: TableDef,
  fk: ForeignKeyDef,
  siblingKeys: readonly ForeignKeyDef[],
): boolean {
  if (fk.onDelete !== "setNull") return false;
  const assigned = assignedBy(child, fk);
  if (child.columns.some(({ id, nullable }) => !nullable && assigned.has(id))) return false;
  if (child.checks.some(({ columnIds }) => columnIds.some((id) => assigned.has(id)))) return false;
  const generated = new Set(
    child.columns.filter(({ generatedSql }) => generatedSql !== null).map(({ id }) => id),
  );
  if (
    generated.size > 0 &&
    child.indexes.some((index) => index.unique && index.columnIds.some((id) => generated.has(id)))
  )
    return false;
  for (const other of siblingKeys) {
    if (other.id === fk.id) continue;
    if (other.columnIds.some((id) => assigned.has(id))) return false;
  }
  return true;
}

/** The rules of its own table that a step can break, or the one it is. */
function refusalsOf({ does, child, assigned }: Step): number {
  if (does === "asks") return 1;
  if (does === "deletes") return 0;
  return (
    child.checks.filter(({ columnIds }) => columnIds.some((id) => assigned.has(id))).length +
    child.columns.filter(({ id, nullable }) => !nullable && assigned.has(id)).length
  );
}

/** Whether what `step` does to a row of its table depends on `other` having met that row first. */
function meets(step: Step, other: Step): boolean {
  if (step.child.id !== other.child.id) return false;
  const { does } = step;
  if (does === other.does && does !== "assigns") return false;
  if (does === "asks" || other.does === "asks") return true;
  // A row that is deleted is the same whether its reference was cleared before, unless that was
  // refused or hid the row from the other key.
  return [step, other].some(
    (one) =>
      refusalsOf(one) > 0 ||
      (one === step ? other : step).key.columnIds.some((id) => one.assigned.has(id)),
  );
}
