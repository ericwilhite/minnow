/**
 * How the foreign-key actions of a statement may run (transaction.ts `#checkWritten`).
 *
 * PostgreSQL runs them row by row: for each parent row its foreign keys in the order they were
 * made, and then, in turn, what those actions' own writes call for. Writing the children of many
 * parent rows together is much faster, and ends the same unless one action changes what another one
 * finds. Which of the two it is follows from the definitions alone, so it is asked once per catalog.
 */
import {
  updateAction,
  type CatalogView,
  type ForeignKeyDef,
  type TableDef,
} from "../access/catalog.js";
import { UnsupportedPlanError } from "../errors.js";
import type { Catalog } from "./catalog.js";

export interface ActionPlan {
  /** An action may change what another one finds: only PostgreSQL's order gives its rows. */
  readonly ordered: boolean;
  /** An action writes: a RESTRICT or NO ACTION only asks. */
  readonly writes: boolean;
  /** How many rules could refuse the statement: with two, which one does depends on the order. */
  readonly refusals: number;
  /**
   * The keys that refuse, whose action leads to a refusal, or without whose action another row would
   * be refused (where not `ordered`).
   */
  readonly refusing: ReadonlySet<number>;
  /** There are such keys, and each only asks about the rows the statement itself deleted. */
  readonly asksFirst: boolean;
  /** A changed key comes back to itself through foreign keys: what follows it changes it again. */
  readonly circles: boolean;
}

/** What one foreign key does to its table when a parent row left or a parent key changed. */
interface Step {
  readonly key: ForeignKeyDef;
  readonly child: TableDef;
  readonly does: "asks" | "deletes" | "assigns";
  /** The columns it writes, with the generated ones, which any assignment may move. */
  readonly assigned: ReadonlySet<number>;
  /** Of these, the columns that may get anything but a NULL. */
  readonly filled: ReadonlySet<number>;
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

const plans = new WeakMap<Catalog, Map<string, ActionPlan>>();

/**
 * The plan of a statement that deleted rows of the tables `parents` and changed keys of the indexes
 * `moved`.
 */
export function actionPlan(
  catalog: Catalog,
  parents: Iterable<number>,
  moved: Iterable<number> = [],
): ActionPlan {
  let known = plans.get(catalog);
  if (known === undefined) plans.set(catalog, (known = new Map<string, ActionPlan>()));
  const tables = [...parents].sort((a, b) => a - b);
  const indexes = [...moved].sort((a, b) => a - b);
  const name = `${tables.join(",")}:${indexes.join(",")}`;
  let plan = known.get(name);
  if (plan === undefined) known.set(name, (plan = planOf(catalog, tables, new Set(indexes))));
  return plan;
}

/**
 * One statement deletes a row of `parent`, gives its key to another row, and rows of `child` still
 * reference it (transaction.ts `#refuseReusedKeys`, registry-following.ts `prepare`).
 */
export const reusedKeyRefusal = (parent: TableDef, child: TableDef): UnsupportedPlanError =>
  new UnsupportedPlanError(
    `a statement that deletes a row of table "${parent.name}" and gives its key to another row while table "${child.name}" references the deleted row: delete it in a statement of its own first`,
  );

/**
 * Rows of a statement take each other's keys in a circle, or an inserted row takes one before it is
 * free, and the order of the triggers can show (owner/moving-references.ts). There is none to follow:
 * PostgreSQL refuses every order of the rows (23505).
 */
export const earlyKeyRefusal = (table: TableDef): UnsupportedPlanError =>
  new UnsupportedPlanError(earlyKey(table));
const earlyKey = (table: TableDef): string =>
  `a statement that gives a row of table "${table.name}" the key of another row before that key is free, such as rows that swap their keys, while the order of its triggers can show: a trigger reads or writes a table that the statement or another trigger writes, or shares a sequence with one. Give the rows free keys, which no row has or had, in a statement of their own`;
/** The same for a row that the statement inserts. A MERGE may still have an order (owner/compose.ts). */
export class EarlyInsertRefusal extends UnsupportedPlanError {
  constructor(table: TableDef) {
    super(earlyKey(table));
  }
}

interface KeyOfParent {
  readonly child: TableDef;
  readonly fk: ForeignKeyDef;
}
const parentKeys = new WeakMap<CatalogView, Map<number, readonly KeyOfParent[]>>();

/**
 * The foreign keys that act when a key of `parentId` changes, in the order they were made
 * (`updateAction`).
 */
export function followersOf(catalog: CatalogView, parentId: number): readonly KeyOfParent[] {
  let known = parentKeys.get(catalog);
  if (known === undefined)
    parentKeys.set(catalog, (known = new Map<number, readonly KeyOfParent[]>()));
  let keys = known.get(parentId);
  if (keys === undefined) {
    keys = catalog.tables
      .flatMap((child) => child.foreignKeys.map((fk) => ({ child, fk })))
      .filter(({ fk }) => fk.parentTableId === parentId)
      .sort((a, b) => a.fk.id - b.fk.id);
    known.set(parentId, keys);
  }
  return keys;
}

const enforcedKeys = new WeakMap<readonly KeyOfParent[], readonly KeyOfParent[]>();

/** The enforced ones of them: only these act when a row of `parentId` leaves. */
export function keysOfParent(catalog: Catalog, parentId: number): readonly KeyOfParent[] {
  const all = followersOf(catalog, parentId);
  let keys = enforcedKeys.get(all);
  if (keys === undefined)
    enforcedKeys.set(
      all,
      (keys = all.filter(({ fk }) => fk.enforced && fk.supportIndexId !== null)),
    );
  return keys;
}

function planOf(
  catalog: Catalog,
  parents: readonly number[],
  moved: ReadonlySet<number>,
): ActionPlan {
  const steps = new Map<string, Step>();
  const reach = (key: ForeignKeyDef, child: TableDef, does: Step["does"], clears = false): Step => {
    const name = `${String(key.id)}:${does}:${String(clears)}`;
    const known = steps.get(name);
    if (known !== undefined) return known;
    const assigned = does === "assigns" ? assignedBy(child, key) : NOTHING;
    const step: Step = {
      key,
      child,
      does,
      assigned,
      filled: clears ? new Set([...assigned].filter((id) => isGenerated(child, id))) : assigned,
      next: [],
    };
    // Before what follows from it: foreign keys may form a cycle.
    steps.set(name, step);
    if (does === "deletes") step.next = removed(child.id);
    else if (does === "assigns") step.next = rekeyed(child, step.assigned, step.filled);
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
        fk.onDelete === "setNull",
      ),
    );
  /** `filled`: the parent's columns that may have got anything but a NULL. */
  const follows = ({ child, fk }: KeyOfParent, filled: boolean): Step => {
    const action = updateAction(fk);
    return action === "restrict" || action === "noAction"
      ? reach(fk, child, "asks")
      : reach(fk, child, "assigns", action === "setNull" || (action !== "setDefault" && !filled));
  };
  const rekeyed = (
    parent: TableDef,
    assigned: ReadonlySet<number>,
    filled: ReadonlySet<number>,
  ): Step[] =>
    followersOf(catalog, parent.id).flatMap((key) => {
      const columns = parent.indexes.find(({ id }) => id === key.fk.parentIndexId)?.columnIds ?? [];
      return columns.some((id) => assigned.has(id))
        ? [
            follows(
              key,
              columns.some((id) => filled.has(id)),
            ),
          ]
        : [];
    });
  for (const parent of parents) removed(parent);
  /** Tables whose rows the statement itself updated. */
  const updated = new Set<number>();
  for (const { id, indexes } of catalog.tables)
    if (indexes.some((index) => moved.has(index.id))) {
      updated.add(id);
      for (const key of followersOf(catalog, id))
        if (moved.has(key.fk.parentIndexId)) follows(key, true);
    }

  const all = [...steps.values()];
  /** Whether a reference that something else wrote may need this step to find its parent. */
  const mends = (step: Step): boolean =>
    step.does === "assigns" &&
    step.filled.size > 0 &&
    (updated.has(step.child.id) ||
      all.some(
        (other) =>
          other !== step &&
          other.child.id === step.child.id &&
          step.key.columnIds.some((id) => other.assigned.has(id)),
      ));
  const refusing = new Set(all.filter((step) => refusalsOf(step) > 0 || mends(step)));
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
    circles: all.some(isInCircle),
  };
}

const NOTHING: ReadonlySet<number> = new Set();

/** Whether the values `step` writes lead to the same step again. */
function isInCircle(step: Step): boolean {
  const met = new Set(step.next);
  // (The walk meets what it adds.)
  for (const { does, next } of met) if (does === "assigns") for (const one of next) met.add(one);
  return step.does === "assigns" && met.has(step);
}

const isGenerated = ({ columns }: TableDef, columnId: number): boolean =>
  columns.some(({ id, generatedSql }) => id === columnId && generatedSql !== null);

function assignedBy(child: TableDef, key: ForeignKeyDef): ReadonlySet<number> {
  const generated = child.columns.filter(({ generatedSql }) => generatedSql !== null);
  return new Set([...key.columnIds, ...generated.map(({ id }) => id)]);
}

/**
 * Whether an ON DELETE SET NULL action on `child` may be batched across a chunk of parent rows
 * without risking a mid-chunk refusal or changing what another foreign key on `child` finds:
 * - none of its assigned columns (nor any generated column) is NOT NULL or checked by a CHECK;
 * - no UNIQUE index or foreign key of `child` holds a generated column (which could map NULL to a
 *   constant);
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
    [...child.indexes.filter(({ unique }) => unique), ...child.foreignKeys].some(({ columnIds }) =>
      columnIds.some((id) => generated.has(id)),
    )
  )
    return false;
  for (const other of siblingKeys) {
    if (other.id === fk.id) continue;
    if (other.columnIds.some((id) => assigned.has(id))) return false;
  }
  return true;
}

/**
 * The rules of its own table that a step can break, or the one it is. A NULL breaks no unique key and
 * needs no parent. A key that follows its parent finds it; what a default names may not be there.
 */
function refusalsOf({ key, does, child, assigned, filled }: Step): number {
  if (does === "asks") return 1;
  if (does === "deletes") return 0;
  const writes = ({ columnIds }: { readonly columnIds: readonly number[] }): boolean =>
    columnIds.some((id) => filled.has(id));
  return (
    child.checks.filter(({ columnIds }) => columnIds.some((id) => assigned.has(id))).length +
    child.columns.filter(({ id, nullable }) => !nullable && assigned.has(id)).length +
    child.indexes.filter((index) => index.unique && writes(index)).length +
    child.foreignKeys.filter(
      (other) =>
        other.enforced &&
        writes(other) &&
        (other.id !== key.id ||
          key.onDelete === "setDefault" ||
          updateAction(key) === "setDefault"),
    ).length
  );
}

/**
 * Whether the two actions of one foreign key never meet, for a MERGE that deletes parents and moves
 * others: they reach the children of different keys. RESTRICT does not see that a row which took the
 * key brought its children along, and a default may be a key that moves.
 */
function staysApart(key: ForeignKeyDef): boolean {
  const { onDelete } = key;
  return onDelete !== "restrict" && onDelete !== "setDefault" && updateAction(key) !== "setDefault";
}

/** Whether what `step` does to a row of its table depends on `other` having met that row first. */
function meets(step: Step, other: Step): boolean {
  if (step.child.id !== other.child.id) return false;
  if (step.key === other.key && staysApart(step.key)) return false;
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
