/**
 * Which sequences a statement and its trigger bodies use, and where the order of their calls shows.
 *
 * PostgreSQL computes a row, fires its BEFORE triggers, writes it, and only then computes the next
 * row; AFTER triggers fire once every row is written. Minnow computes all rows of a command first.
 * The two agree unless a BEFORE trigger's bodies use a sequence the command's own rows use too:
 * PostgreSQL then hands its values out in turn (`rowsMeetSequences`).
 */
import { updateAction, type CatalogView, type TableDef } from "../access/catalog.js";
import type { TriggerBody, TriggerDef, TriggerEvent } from "../access/trigger-def.js";
import type { PhysicalPlan, ScalarExpr } from "../ir/ir.js";
import { VOLATILE_FUNCTIONS } from "../ir/functions.js";
import { integerLiteralValue } from "../lower/literals.js";

/** The refusal (0A000) where `rowsMeetSequences` and a statement writes more than one row. */
export const SHARED_SEQUENCE =
  "several rows and their BEFORE trigger taking values from the same sequence";

export interface SequenceUse {
  /** Sequences whose next value is taken, or that a written value may move. */
  readonly advanced: ReadonlySet<number>;
  /** Sequences whose last value is read (`currval`). */
  readonly read: ReadonlySet<number>;
}

/** Calls `visit` for every function call in a plan or expression, once per occurrence. */
function calls(value: unknown, visit: (call: Extract<ScalarExpr, { op: "call" }>) => void): void {
  if (Array.isArray(value)) {
    for (const item of value) calls(item, visit);
    return;
  }
  if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return;
  const node = value as { readonly op?: unknown };
  if (node.op === "literal" || node.op === "param") return;
  if (node.op === "call") visit(value as Extract<ScalarExpr, { op: "call" }>);
  for (const child of Object.values(value)) calls(child, visit);
}

/** The sequences the calls in `value` name, one entry per call. */
export function sequenceCalls(
  value: unknown,
): ReadonlyArray<{ readonly id: number; readonly advances: boolean }> {
  const found: Array<{ readonly id: number; readonly advances: boolean }> = [];
  calls(value, (call) => {
    if (call.fn !== "nextval" && call.fn !== "currval") return;
    const id = call.args[0] === undefined ? null : integerLiteralValue(call.args[0]);
    // Lowering resolves every sequence name to its id (lower/expressions.ts).
    if (id === null) throw new TypeError("A sequence call names no sequence");
    found.push({ id: Number(id), advances: call.fn === "nextval" });
  });
  return found;
}

/** Whether `value` calls a function that answers differently each time. */
export function callsVolatile(value: unknown): boolean {
  let found = false;
  calls(value, (call) => {
    if (VOLATILE_FUNCTIONS.has(call.fn)) found = true;
  });
  return found;
}

const uses = new WeakMap<PhysicalPlan, { readonly table: TableDef; readonly use: SequenceUse }>();

function useOf(value: unknown): { readonly advanced: Set<number>; readonly read: Set<number> } {
  const use = { advanced: new Set<number>(), read: new Set<number>() };
  for (const { id, advances } of sequenceCalls(value)) (advances ? use.advanced : use.read).add(id);
  return use;
}

/** What one modification uses, its writes into columns that move their own sequence included. */
export function sequenceUse(plan: PhysicalPlan, catalog: CatalogView): SequenceUse {
  const { root } = plan;
  const table = root.op === "modify" ? catalog.table(root.tableId) : undefined;
  if (root.op !== "modify" || table === undefined)
    throw new TypeError("Sequence use of something that writes no table");
  const known = uses.get(plan);
  if (known?.table === table) return known.use;
  const use = useOf([plan.root, plan.initPlans]);
  if (root.kind !== "delete")
    for (const column of table.columns)
      if (column.autoIncrement === true && column.identitySequence !== null)
        use.advanced.add(column.identitySequence);
  uses.set(plan, { table, use });
  return use;
}

/** Whether one of the two takes values that the other takes or reads. */
export function sequencesMeet(a: SequenceUse, b: SequenceUse): boolean {
  const shares = (from: SequenceUse, by: SequenceUse): boolean =>
    [...from.advanced].some((id) => by.advanced.has(id) || by.read.has(id));
  return shares(a, b) || shares(b, a);
}

/** Whether a column's DEFAULT may take or read a sequence value. Its stored text decides, so a
 * name that merely looks like one counts too. */
function defaultUsesSequence(table: TableDef, columnIds: readonly number[]): boolean {
  return table.columns.some(
    (column) =>
      columnIds.includes(column.id) &&
      (column.identitySequence !== null || /nextval|currval/i.test(column.defaultSql ?? "")),
  );
}

/**
 * The sequences that DEFAULT of these columns may use: each one whose name stands in the stored text,
 * and all of them if none does.
 */
export function defaultSequences(
  { sequences }: CatalogView,
  table: TableDef,
  columnIds: readonly number[],
): number[] {
  return table.columns
    .filter(({ id }) => columnIds.includes(id) && defaultUsesSequence(table, [id]))
    .flatMap(({ identitySequence, defaultSql }) => {
      if (identitySequence !== null) return [identitySequence];
      const named = sequences.filter(({ name }) =>
        defaultSql?.includes(name.replaceAll("'", "''")),
      );
      return (named.length > 0 ? named : sequences).map(({ id }) => id);
    });
}

/**
 * Whether the BEFORE triggers of `plan`'s rows, with everything their bodies fire in turn, use a
 * sequence that the statement's input uses too (what it computes for a row later, such as the
 * assignments of ON CONFLICT, is in turn anyway). `lowered` answers null for a body that cannot
 * run.
 */
export function rowsMeetSequences(
  plan: PhysicalPlan,
  events: readonly TriggerEvent[],
  catalog: CatalogView,
  lowered: (body: TriggerBody) => PhysicalPlan | null,
): boolean {
  const { root } = plan;
  if (root.op !== "modify" || catalog.triggers.length === 0) return false;
  const own = useOf([root.input, plan.initPlans]);
  if (own.advanced.size === 0 && own.read.size === 0) return false;
  const seen = new Set<string>();
  const pending: Array<{ readonly tableId: number; readonly event: TriggerEvent }> = [];
  /** Whether a body of these triggers meets the rows; queues what it writes. */
  const meets = (triggers: readonly TriggerDef[]): boolean =>
    triggers.some((trigger) =>
      trigger.statements.some((body) => {
        const fired = lowered(body);
        if (fired === null) return false;
        pending.push({ tableId: body.targetTableId, event: body.kind });
        return sequencesMeet(own, sequenceUse(fired, catalog));
      }),
    );
  if (
    meets(
      catalog.triggers.filter(
        ({ tableId, timing, event }) =>
          tableId === root.tableId && timing === "before" && events.includes(event),
      ),
    )
  )
    return true;
  for (let write = pending.pop(); write !== undefined; write = pending.pop()) {
    const { tableId, event } = write;
    const key = `${String(tableId)}:${event}`;
    if (seen.has(key)) continue;
    seen.add(key);
    if (meets(catalog.triggers.filter((t) => t.tableId === tableId && t.event === event)))
      return true;
    if (event === "insert") continue;
    // The write's foreign-key actions change its child rows.
    for (const child of catalog.tables)
      for (const reference of child.foreignKeys) {
        if (reference.parentTableId !== tableId) continue;
        if (!reference.enforced && event === "delete") continue;
        const action = event === "delete" ? reference.onDelete : updateAction(reference);
        if (action === "noAction" || action === "restrict") continue;
        if (action === "setDefault" && defaultUsesSequence(child, reference.columnIds)) return true;
        pending.push({
          tableId: child.id,
          event: event === "delete" && action === "cascade" ? "delete" : "update",
        });
      }
  }
  return false;
}
