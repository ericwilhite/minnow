/**
 * Whether a trigger body of a statement can meet a reference that the statement moves.
 *
 * PostgreSQL's AFTER queue holds, for each changed parent row, its foreign-key actions among its
 * triggers, and then the next row's. A body that looks up children by an old or a new key sees those of
 * the rows before it moved, and the others not yet. Moving the children of all parent rows at once is
 * faster and lets rows swap their keys. It gives the same rows only where no body can tell.
 *
 * The answer follows from the definitions. It is "yes" wherever they do not prove a "no".
 */
import { updateAction, type CatalogView, type TableDef } from "../access/catalog.js";
import type { TriggerBody, TriggerEvent } from "../access/trigger-def.js";
import type { PhysicalPlan } from "../ir/ir.js";

export interface Write {
  readonly tableId: number;
  readonly event: TriggerEvent;
  /** The columns an UPDATE assigns; null: any. */
  readonly assigned: readonly number[] | null;
}

interface Caused extends Write {
  /** Who wrote it: the statement, one of its own BEFORE bodies, or another body; or their actions. */
  readonly by: "statement" | "early body" | "body";
}

const NONE: ReadonlySet<number> = new Set();

/** `own`: what the statement itself may do to its table. */
export function bodyMeetsMoves(
  catalog: CatalogView,
  own: readonly Write[],
  planOf: (body: TriggerBody) => PhysicalPlan,
): boolean {
  const writes: Caused[] = own.map((write) => ({ ...write, by: "statement" }));
  /** The bodies that run once references may have moved. */
  const bodies = new Set<TriggerBody>();
  /** Per table, the columns that an ON UPDATE action writes, and those computed from them. */
  const moving = new Map<number, Set<number>>();
  const seen = new Set<string>();
  // (The walk meets what it adds.)
  for (const write of writes) {
    const { tableId, event, by } = write;
    const name = `${by}:${String(tableId)}:${event}:${write.assigned?.join() ?? ""}`;
    if (seen.has(name)) continue;
    seen.add(name);
    const table = tableOf(catalog, tableId);
    for (const { timing, statements } of firedBy(catalog, write))
      for (const body of statements) {
        // Those of the statement's own rows run before any action does.
        const isEarly = by === "statement" && timing === "before" && tableId === own[0]?.tableId;
        if (!isEarly) bodies.add(body);
        writes.push({
          tableId: body.targetTableId,
          event: body.kind,
          assigned: body.kind === "update" ? body.assignedColumnIds : null,
          by: isEarly ? "early body" : "body",
        });
      }
    if (event === "insert") continue;
    for (const { child, columnIds, action } of actionsOf(catalog, table, write)) {
      if (action === "restrict" || action === "noAction") continue;
      if (event === "delete" && action === "cascade") {
        writes.push({ tableId: child.id, event: "delete", assigned: null, by });
        continue;
      }
      const assigned = withGenerated(child, columnIds);
      writes.push({ tableId: child.id, event: "update", assigned, by });
      if (event === "delete") continue;
      let columns = moving.get(child.id);
      if (columns === undefined) moving.set(child.id, (columns = new Set()));
      for (const id of assigned) columns.add(id);
    }
  }
  if (moving.size === 0) return false;

  const movingOf = (tableId: number): ReadonlySet<number> => moving.get(tableId) ?? NONE;
  const moves = (tableId: number, columnIds: readonly number[]): boolean =>
    columnIds.some((id) => movingOf(tableId).has(id));
  for (const body of bodies) {
    if (
      moves(
        body.targetTableId,
        body.columns.map(({ columnId }) => columnId),
      )
    )
      return true;
    // (Its plan reads the target for the rows it changes, too.)
    const readsRows = /\bselect\b/iu.test(body.sql);
    if (readsRows && tablesOf(planOf(body)).some((id) => movingOf(id).size > 0)) return true;
  }
  // What a body wrote, and what followed from it.
  for (const write of writes) {
    if (write.by !== "body") continue;
    const { tableId, event } = write;
    const table = tableOf(catalog, tableId);
    const assigned = write.assigned === null ? null : withGenerated(table, write.assigned);
    const assigns = (columnIds: readonly number[]): boolean =>
      event === "insert" || assigned === null || columnIds.some((id) => assigned.includes(id));
    if (event === "insert" && movingOf(tableId).size > 0) return true;
    if (
      firedBy(catalog, write).some(({ statements }) =>
        statements.some(({ bindings }) =>
          moves(
            tableId,
            bindings.map(({ columnId }) => columnId),
          ),
        ),
      )
    )
      return true;
    if (event !== "insert")
      for (const { child, columnIds } of actionsOf(catalog, table, write))
        if (moves(child.id, columnIds)) return true;
    if (event === "delete") continue;
    // The rules that an INSERT or UPDATE is held to.
    if (assigned !== null && moves(tableId, assigned)) return true;
    if (table.checks.some(({ columnIds }) => moves(tableId, columnIds))) return true;
    if (
      table.indexes.some(
        ({ unique, columnIds }) => unique && assigns(columnIds) && moves(tableId, columnIds),
      )
    )
      return true;
    for (const { enforced, columnIds, parentTableId, parentIndexId } of table.foreignKeys) {
      if (!enforced || !assigns(columnIds)) continue;
      const key = tableOf(catalog, parentTableId).indexes.find(({ id }) => id === parentIndexId);
      if (key !== undefined && moves(parentTableId, key.columnIds)) return true;
    }
  }
  return false;
}

function tableOf(catalog: CatalogView, id: number): TableDef {
  const table = catalog.table(id);
  if (table === undefined) throw new TypeError("Missing table of a trigger body");
  return table;
}

const firedBy = ({ triggers }: CatalogView, { tableId, event }: Write) =>
  triggers.filter((trigger) => trigger.tableId === tableId && trigger.event === event);

/** An assignment may move any generated column. */
const withGenerated = (table: TableDef, columnIds: readonly number[]): readonly number[] => [
  ...columnIds,
  ...table.columns.filter(({ generatedSql }) => generatedSql !== null).map(({ id }) => id),
];

/** The foreign keys that an UPDATE or DELETE of rows of `table` calls on. */
function actionsOf(catalog: CatalogView, table: TableDef, { event, assigned }: Write) {
  const columns = assigned === null ? null : withGenerated(table, assigned);
  return catalog.tables.flatMap((child) =>
    child.foreignKeys.flatMap((fk) => {
      if (fk.parentTableId !== table.id) return [];
      const { columnIds } = fk;
      if (event === "delete") return fk.enforced ? [{ child, columnIds, action: fk.onDelete }] : [];
      const key = table.indexes.find(({ id }) => id === fk.parentIndexId);
      const changes = columns === null || key?.columnIds.some((id) => columns.includes(id));
      return changes === true ? [{ child, columnIds, action: updateAction(fk) }] : [];
    }),
  );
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
