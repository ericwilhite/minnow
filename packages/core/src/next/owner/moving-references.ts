/**
 * Whether a statement that moves references must do so row by row, because its triggers could tell.
 *
 * PostgreSQL's AFTER queue holds, for each changed parent row, its foreign-key actions among its
 * triggers, and then the next row's. A body that looks up children by an old or a new key sees those of
 * the rows before it moved, and the others not yet; and the triggers of the children, which the actions
 * fire, have their places among all others. Moving the children of all parent rows at once is faster and
 * lets rows swap their keys, but it changes that order.
 *
 * So the answer is "yes" as soon as a trigger can fire, unless the order provably does not show: the
 * parts of the statement (its own writes with the foreign-key actions, and each trigger with all that
 * follows from its bodies) then share no table that one of them writes, and no sequence. Two of them may
 * add rows to one table.
 */
import { updateAction, type CatalogView, type TableDef } from "../access/catalog.js";
import type { TriggerBody, TriggerDef, TriggerEvent } from "../access/trigger-def.js";
import type { PhysicalPlan } from "../ir/ir.js";
import { defaultSequences, sequencesMeet, sequenceUse } from "./sequence-order.js";

export interface Write {
  readonly tableId: number;
  readonly event: TriggerEvent;
  /** The columns an UPDATE assigns; null: any. */
  readonly assigned: readonly number[] | null;
}
/** Null for a body that is nested too deep to run. */
type PlanOf = (body: TriggerBody) => PhysicalPlan | null;

/** The tables and the sequences that a part of a statement uses. */
interface Part {
  /** Tables with new rows, with changed or deleted ones, and those it reads. */
  readonly adds: Set<number>;
  readonly changes: Set<number>;
  readonly reads: Set<number>;
  readonly sequences: { readonly advanced: Set<number>; readonly read: Set<number> };
}

/** `own`: what the statement itself may do to its table. */
export function bodyMeetsMoves(
  catalog: CatalogView,
  own: readonly Write[],
  planOf: PlanOf,
): boolean {
  const asked = new Set<string>();
  /** For a statement, and for each one that its bodies run: that has a queue of its own. */
  const meets = (writes: readonly Write[]): boolean => {
    const name = writes.map(nameOf).join(";");
    if (asked.has(name)) return false;
    asked.add(name);
    const { part, moves, fired } = statementOf(catalog, writes);
    const parts = [part];
    for (const [trigger, { isSplit, isEarly }] of fired) {
      if (!moves || isEarly) continue;
      const of = triggerOf(catalog, trigger, planOf);
      // Different actions of one round fire it: their order is not that of the rows either.
      if (isSplit && meet(of, of)) return true;
      if (parts.some((other) => meet(of, other))) return true;
      parts.push(of);
    }
    return [...fired.keys()].some(({ statements }) =>
      statements.some((body) => planOf(body) !== null && meets([writeOf(body)])),
    );
  };
  return meets(own);
}

/** A write of a statement, or of one of its foreign-key actions. */
interface Step {
  readonly write: Write;
  /** Whether more than one chain of foreign keys leads to it. */
  readonly isSplit: boolean;
}

interface Fired {
  /** More than one chain of foreign keys leads to it in one round. */
  readonly isSplit: boolean;
  /** A BEFORE trigger of the statement's own rows: it runs ahead of all actions. */
  readonly isEarly: boolean;
}

/** The writes of a statement and its foreign-key actions, without what the triggers do that they fire. */
function statementOf(
  catalog: CatalogView,
  own: readonly Write[],
): {
  readonly part: Part;
  /** It moves references, or it may delete a row whose key another one takes. */
  readonly moves: boolean;
  readonly fired: ReadonlyMap<TriggerDef, Fired>;
} {
  const part = emptyPart();
  const fired = new Map<TriggerDef, Fired>();
  const isMixed = own.some(({ event }) => event === "delete") && own.length > 1;
  let moves = false;
  /** By the write that leads to each and the foreign key; the statement's own have no key. */
  let steps = new Map<string, Step>(own.map((write) => [nameOf(write), { write, isSplit: false }]));
  let isOwn = true;
  const seen = new Set<string>();
  // The queue works in rounds: what the actions of one lead to is the next. Rows that reference their
  // own table can go on, so it ends where a round leads to nothing new.
  while (steps.size > 0) {
    const round = [...steps].map(([name, { isSplit }]) => `${name}:${String(isSplit)}`).sort();
    if (seen.has(round.join())) break;
    seen.add(round.join());
    const next = new Map<string, Step>();
    for (const [name, { write, isSplit }] of steps) {
      const others = [...steps].filter(([other]) => other !== name);
      const isShared = ({ tableId, event }: Write): boolean =>
        tableId === write.tableId && event === write.event;
      for (const trigger of firedBy(catalog, write)) {
        const known = fired.get(trigger);
        fired.set(trigger, {
          isSplit:
            isSplit || known?.isSplit === true || others.some(([, other]) => isShared(other.write)),
          isEarly: isOwn && trigger.timing === "before",
        });
      }
      const actions = new Map(touch(catalog, part, write).map((each) => [each.key, each.write]));
      if (actions.size > 0 && (write.event === "update" || isMixed)) moves = true;
      for (const [key, caused] of actions)
        next.set(key, { write: caused, isSplit: isSplit || next.has(key) });
    }
    steps = next;
    isOwn = false;
  }
  return { part, moves, fired };
}

/** What a trigger does, with the triggers and the foreign-key actions that follow. */
function triggerOf(catalog: CatalogView, trigger: TriggerDef, planOf: PlanOf): Part {
  const part = emptyPart();
  const writes: Write[] = [];
  const seen = new Set<string>();
  const run = ({ statements }: TriggerDef): void => {
    for (const body of statements) {
      const plan = planOf(body);
      if (plan === null) continue;
      // (A plain INSERT names its target only to add to it.)
      if (body.kind !== "insert" || /\b(?:select|match)\b/iu.test(body.sql))
        for (const id of tablesOf(plan)) part.reads.add(id);
      const { advanced, read } = sequenceUse(plan, catalog);
      for (const id of advanced) part.sequences.advanced.add(id);
      for (const id of read) part.sequences.read.add(id);
      writes.push(writeOf(body));
    }
  };
  run(trigger);
  // (The walk meets what it adds.)
  for (const write of writes) {
    if (seen.has(nameOf(write))) continue;
    seen.add(nameOf(write));
    for (const each of firedBy(catalog, write)) run(each);
    for (const { write: caused } of touch(catalog, part, write)) writes.push(caused);
  }
  return part;
}

/**
 * Enters what a write and its rules use, and gives the foreign-key actions that write in turn. Foreign
 * keys from the same columns to the same key have one name: the action of the first leaves no row to
 * the others.
 */
function touch(catalog: CatalogView, part: Part, write: Write) {
  const { event, assigned } = write;
  const table = tableOf(catalog, write.tableId);
  (event === "insert" ? part.adds : part.changes).add(table.id);
  if (event !== "delete")
    for (const { enforced, parentTableId } of table.foreignKeys)
      if (enforced) part.reads.add(parentTableId);
  if (event === "insert") return [];
  return catalog.tables.flatMap((child) =>
    child.foreignKeys.flatMap((fk) => {
      if (fk.parentTableId !== table.id || (event === "delete" && !fk.enforced)) return [];
      const key = table.indexes.find(({ id }) => id === fk.parentIndexId);
      const changes = key?.columnIds.some(
        (id) =>
          assigned === null ||
          assigned.includes(id) ||
          // An assignment may move any generated column.
          table.columns.some((column) => column.id === id && column.generatedSql !== null),
      );
      if (event === "update" && changes === false) return [];
      const action = event === "delete" ? fk.onDelete : updateAction(fk);
      part.reads.add(child.id);
      if (action === "restrict" || action === "noAction") return [];
      if (action === "setDefault")
        for (const id of defaultSequences(catalog, child, fk.columnIds))
          part.sequences.advanced.add(id);
      const next: Write =
        event === "delete" && action === "cascade"
          ? { tableId: child.id, event, assigned: null }
          : { tableId: child.id, event: "update", assigned: fk.columnIds };
      const way = action === "follow" ? "cascade" : action;
      const { parentTableId, parentIndexId, columnIds } = fk;
      const name = [child.id, columnIds.join(), parentTableId, parentIndexId, event, way].join(":");
      return [{ key: name, write: next }];
    }),
  );
}

const emptyPart = (): Part => ({
  adds: new Set(),
  changes: new Set(),
  reads: new Set(),
  sequences: { advanced: new Set(), read: new Set() },
});

const share = (a: ReadonlySet<number>, b: ReadonlySet<number>): boolean =>
  [...a].some((id) => b.has(id));

const disturbs = ({ adds, changes }: Part, other: Part): boolean =>
  share(adds, other.reads) ||
  share(changes, other.adds) ||
  share(changes, other.changes) ||
  share(changes, other.reads);

const meet = (a: Part, b: Part): boolean =>
  disturbs(a, b) || disturbs(b, a) || sequencesMeet(a.sequences, b.sequences);

const nameOf = ({ tableId, event, assigned }: Write): string =>
  `${String(tableId)}:${event}:${assigned?.join() ?? ""}`;

const writeOf = (body: TriggerBody): Write => ({
  tableId: body.targetTableId,
  event: body.kind,
  assigned: body.kind === "update" ? body.assignedColumnIds : null,
});

const firedBy = ({ triggers }: CatalogView, { tableId, event }: Write): TriggerDef[] =>
  triggers.filter((trigger) => trigger.tableId === tableId && trigger.event === event);

function tableOf(catalog: CatalogView, id: number): TableDef {
  const table = catalog.table(id);
  if (table === undefined) throw new TypeError("Missing table of a trigger body");
  return table;
}

/** The tables that a plan names. */
function tablesOf(value: unknown): number[] {
  if (Array.isArray(value)) return value.flatMap(tablesOf);
  if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return [];
  const { tableId } = value as { readonly tableId?: unknown };
  return [
    ...(typeof tableId === "number" ? [tableId] : []),
    ...Object.values(value).flatMap(tablesOf),
  ];
}
