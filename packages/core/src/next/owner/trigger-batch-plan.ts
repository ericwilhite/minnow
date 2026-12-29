/**
 * Which FOR EACH ROW trigger bodies and explicit foreign-key actions may run for many rows at
 * once, and what they compute.
 *
 * A row trigger runs its bodies once per row, in order, and each run sees what the earlier ones
 * wrote. Running a body for a batch of rows is right only where that order leaves nothing a
 * statement, a later body or an error could tell. `triggerBatchPlan` answers with a plan where the
 * definitions prove it, and with null everywhere else: the statement then runs row by row
 * (row-trigger-hooks.ts, native-command.ts), which stays the reference for every order this file
 * does not reason about. `bodyRows` says which bodies need no query there either (body-rows.ts).
 *
 * What it accepts:
 * - `INSERT ... VALUES` over NEW/OLD, constants and the statement clock.
 * - `UPDATE`/`DELETE` that finds its rows by equality on every column of one index. Rows of the
 *   batch that reach the same target are applied one after the other (trigger-batches.ts).
 *
 * What it refuses, each because a row-at-a-time run could differ:
 * - a target the statement writes in any other way: the target of a trigger of another table, event
 *   or timing, the statement's own table, or one a foreign-key action writes (the order between the
 *   two kinds of write would show);
 * - a target whose own triggers the body would fire (nesting, recursion depth);
 * - a body that changes a key another table references, a foreign key, a unique key, or a column its
 *   own lookups use (a violation or a match could come and go between two rows);
 * - an INSERT or DELETE of rows other tables reference, or an INSERT whose parent rows the statement
 *   also writes (whether the parent is there would depend on the moment);
 * - a sequence that two writers use, the statement being one: PostgreSQL hands its values out event
 *   by event (`checkSequences`). `random()` and `gen_random_uuid()` have no order to keep, and one
 *   writer's values follow its rows;
 * - `UPDATE`/`DELETE` bodies that use a sequence, or choose their rows by a random value;
 * - subqueries and full-text calls.
 *
 * ON DELETE SET DEFAULT and the actions ON UPDATE names (`explicitActions`) run for every parent
 * row together too, in the writer (write/transaction.ts `#rounds`). PostgreSQL runs them parent by
 * parent, so they qualify only where no row is written twice and no table is both written and
 * asked for references. What depends on the keys themselves is decided there.
 */
import {
  followsOnly,
  type CatalogView,
  type ForeignKeyDef,
  type IndexDef,
  type TableDef,
} from "../access/catalog.js";
import type { ReferentialActions, TableRules } from "../access/modify.js";
import type {
  TriggerBinding,
  TriggerBody,
  TriggerDef,
  TriggerEvent,
} from "../access/trigger-def.js";
import { tableRuleProgram } from "../exec/rule-program.js";
import { statementRuleReach } from "../exec/statement-reach.js";
import type { PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type { Vector } from "../vector/vector.js";
import { callsVolatile, sequenceCalls, sequencesMeet, sequenceUse } from "./sequence-order.js";

/**
 * Expressions read one row of [event columns, then the target's `fixed` columns, then its `state`
 * columns]; the statement clock is parameter slot 0.
 */
export interface KeyedBody {
  readonly kind: "update" | "delete";
  /** The part of WHERE that reads the event alone: it is settled before any target is looked up. */
  readonly eventFilter: ScalarExpr | null;
  readonly index: IndexDef;
  /** The keys it looks up, each one value per index column, over the event columns. */
  readonly keys: ReadonlyArray<readonly ScalarExpr[]>;
  readonly filter: ScalarExpr | null;
  /** Per `state` column: its new value, or null where this body leaves it. */
  readonly values: ReadonlyArray<ScalarExpr | null>;
}

export interface InsertTarget {
  readonly kind: "insert";
  readonly table: TableDef;
  /** One value per table column, for each row the bodies insert per event, in firing order. */
  readonly tuples: ReadonlyArray<readonly ScalarExpr[]>;
  /** Columns some tuple takes from a sequence, where several tuples share the table: their values
   * are asked for one event and tuple at a time. */
  readonly ordered: ReadonlySet<number>;
}

export interface KeyedTarget {
  readonly kind: "keyed";
  readonly table: TableDef;
  readonly bodies: readonly KeyedBody[];
  /** Columns read and never changed. */
  readonly fixed: readonly number[];
  /** Columns some body assigns. */
  readonly state: readonly number[];
  readonly checks: readonly ScalarExpr[];
}

/** The rows one table's event captures, and the targets its bodies write. */
export interface EventBatch {
  readonly tableId: number;
  readonly event: TriggerEvent;
  /** Column ids of the old row, then of the new row: the event columns. */
  readonly old: readonly number[];
  readonly next: readonly number[];
  readonly types: readonly PhysicalType[];
  readonly targets: ReadonlyArray<InsertTarget | KeyedTarget>;
}

export interface TriggerBatchPlan {
  readonly events: readonly EventBatch[];
  /** Null where every action is one the ordinary write path runs anyway. */
  readonly actions: ReferentialActions | null;
  /** Every table the statement may write. */
  readonly tables: readonly number[];
}

export interface TriggerBatchSource {
  readonly catalog: CatalogView;
  readonly rules: (tableId: number) => TableRules;
  /** The default expressions of a table's columns; a column without one has none. */
  readonly defaults: (
    table: TableDef,
  ) => ReadonlyArray<{ readonly columnId: number; readonly expr: ScalarExpr }>;
  /** A stored body's plan, or null when it cannot run at all (the row path then says why). */
  readonly lower: (body: TriggerBody) => PhysicalPlan | null;
}

/** Thrown inside this module only: the statement runs row by row. */
class RowByRow extends Error {}
function rowByRow(): never {
  throw new RowByRow();
}

type Modify = Extract<Rel, { op: "modify" }>;

interface Write {
  readonly tableId: number;
  readonly event: TriggerEvent;
  readonly assigned: ReadonlySet<number>;
  /** The foreign key whose action writes; null for the statement's own write. */
  readonly key: ForeignKeyDef | null;
  /** That action. */
  readonly action: ForeignKeyDef["onUpdate"] | ForeignKeyDef["onDelete"] | null;
}

/** What a statement and its foreign-key actions write and ask. */
interface Reach {
  readonly writes: readonly Write[];
  /** Tables only asked whether they hold a key that leaves (RESTRICT, NO ACTION). */
  readonly asked: ReadonlySet<number>;
  /** An action the ordinary write path does not run by itself is among them. */
  readonly explicit: boolean;
}

export function triggerBatchPlan(
  plan: PhysicalPlan,
  source: TriggerBatchSource,
): TriggerBatchPlan | null {
  try {
    const { root } = plan;
    if (root.op !== "modify") return null;
    return build(plan, root, source);
  } catch (error) {
    if (error instanceof RowByRow) return null;
    throw error;
  }
}

function build(plan: PhysicalPlan, root: Modify, source: TriggerBatchSource): TriggerBatchPlan {
  const { catalog } = source;
  const reach = rowWrites(catalog, root);
  const rows = reach.writes;
  const written = new Set(rows.map((write) => write.tableId));
  const fired = rows.flatMap((write) => {
    const triggers = firing(catalog, write);
    // Rows that two foreign keys reach, or that the statement writes itself too, may be written
    // twice, by either first. (ON CONFLICT inserts or updates a row, never both.)
    if (
      triggers.length > 0 &&
      rows.some(
        (other) =>
          other !== write &&
          other.tableId === write.tableId &&
          (other.key !== null || write.key !== null),
      )
    )
      rowByRow();
    return triggers.length === 0 ? [] : [{ write, triggers }];
  });
  const targets = new Map<number, string>();
  for (const { write, triggers } of fired)
    for (const trigger of triggers)
      for (const body of trigger.statements) {
        const writer = `${String(write.tableId)}:${write.event}:${trigger.timing}`;
        if (
          written.has(body.targetTableId) ||
          (reach.explicit && reach.asked.has(body.targetTableId)) ||
          (targets.get(body.targetTableId) ?? writer) !== writer
        )
          rowByRow();
        targets.set(body.targetTableId, writer);
      }
  const tables = [...written, ...targets.keys()];
  checkSequences(plan, fired, source);
  const events = fired.map(({ write, triggers }) =>
    eventBatch(source, write, triggers, root.tableId, written, targets),
  );
  return { events, tables, actions: reach.explicit ? explicitActions(source, reach) : null };
}

/**
 * One sequence, one writer: the statement, or the bodies that insert into one table. Rows of one
 * writer take their values in PostgreSQL's order; between two, the order would show.
 */
function checkSequences(
  plan: PhysicalPlan,
  fired: ReadonlyArray<{ readonly write: Write; readonly triggers: readonly TriggerDef[] }>,
  { catalog, lower }: TriggerBatchSource,
): void {
  const writers = [{ writer: "", use: sequenceUse(plan, catalog) }];
  for (const { write, triggers } of fired)
    for (const { statements } of triggers)
      for (const body of statements) {
        const use = sequenceUse(lower(body) ?? rowByRow(), catalog);
        if (use.advanced.size + use.read.size === 0) continue;
        if (body.kind !== "insert") rowByRow();
        const writer = `${String(write.tableId)}:${write.event}:${String(body.targetTableId)}`;
        for (const other of writers)
          if (other.writer !== writer && sequencesMeet(other.use, use)) rowByRow();
        writers.push({ writer, use });
      }
}

/** The defaults the actions write, once nothing in the definitions stands against `together`. */
function explicitActions(source: TriggerBatchSource, { writes, asked }: Reach): ReferentialActions {
  const { catalog } = source;
  const written = new Set(writes.map(({ tableId }) => tableId));
  // A row that two keys reach, or one asked for by one key and written through another, is met in
  // PostgreSQL's order of the parent rows.
  // (No row is written by two of the statement's own writes.)
  const own = writes.filter(({ key }) => key === null).length;
  if (written.size < writes.length - own + 1 || [...asked].some((id) => written.has(id)))
    rowByRow();
  const defaults = new Map<number, readonly Vector[]>();
  for (const { tableId, event, assigned, key, action } of writes) {
    if (key === null || event !== "update") continue;
    const child = tableOf(catalog, tableId);
    if (child.columns.some((column) => column.generatedSql !== null && isKey(key, column.id)))
      rowByRow();
    // Another reference over the same columns: whether its parent is there depends on the moment.
    if (
      child.foreignKeys.some(
        (other) =>
          other.id !== key.id &&
          other.enforced &&
          written.has(other.parentTableId) &&
          other.columnIds.some((id) => assigned.has(id)),
      )
    )
      rowByRow();
    if (action !== "setDefault") continue;
    const ownDefaults = source.defaults(child);
    defaults.set(
      key.id,
      key.columnIds.map((id) => {
        const expr = ownDefaults.find(({ columnId }) => columnId === id)?.expr ?? rowByRow();
        const type = child.columns.find((column) => column.id === id)?.type ?? rowByRow();
        // Anything but a constant is left to the row path, which evaluates it for each parent.
        if (expr.op !== "literal" || !samePhysicalType(expr.type, type)) rowByRow();
        return expr.value;
      }),
    );
  }
  return { defaults };
}

const isKey = (key: ForeignKeyDef, columnId: number): boolean => key.columnIds.includes(columnId);

function tableOf(catalog: CatalogView, id: number): TableDef {
  return catalog.table(id) ?? rowByRow();
}

/** What the statement itself does to its table's rows. */
function ownWrites(
  catalog: CatalogView,
  root: Modify,
): ReadonlyArray<{ readonly event: TriggerEvent; readonly assigned: readonly number[] }> {
  const { kind, onConflict, merge } = root;
  if (kind === "insert" || kind === "update" || kind === "delete")
    return [{ event: kind, assigned: root.assigned }];
  if (kind === "merge" && merge !== undefined) {
    const assigned = new Map<TriggerEvent, readonly number[]>();
    for (const { action } of merge.actions)
      if (action.kind !== "nothing")
        assigned.set(action.kind, [
          ...(assigned.get(action.kind) ?? []),
          ...(action.kind === "update" ? action.assigned : []),
        ]);
    return [...assigned].map(([event, columns]) => ({ event, assigned: columns }));
  }
  if (kind !== "upsert" || onConflict === null) rowByRow();
  // BEFORE INSERT fires for the rows that conflict too, and only written rows are captured.
  if (
    catalog.triggers.some(
      ({ tableId, event, timing }) =>
        tableId === root.tableId && event === "insert" && timing === "before",
    )
  )
    rowByRow();
  const insert = { event: "insert" as const, assigned: root.assigned };
  return onConflict.action === "nothing"
    ? [insert]
    : [insert, { event: "update", assigned: onConflict.assignments.map(({ column }) => column) }];
}

/** The statement's own writes and those of its foreign-key actions, one entry per foreign key. */
function rowWrites(catalog: CatalogView, root: Modify): Reach {
  const { tableId } = root;
  const writes: Write[] = ownWrites(catalog, root).map(({ event, assigned }) => ({
    tableId,
    event,
    assigned: changed(tableOf(catalog, tableId), assigned),
    key: null,
    action: null,
  }));
  const asked = new Set<number>();
  const needsActions = statementRuleReach(catalog, tableId, root).unsupportedReferentialActions;
  let explicit = false;
  const seen = new Set<string>();
  // (The walk meets the writes it adds.)
  for (const write of writes) {
    if (write.event === "insert") continue;
    const parent = tableOf(catalog, write.tableId);
    for (const child of catalog.tables)
      for (const key of child.foreignKeys) {
        if (key.parentTableId !== parent.id) continue;
        const columns = parent.indexes.find((index) => index.id === key.parentIndexId)?.columnIds;
        const removed = write.event === "delete";
        if (removed) {
          if (!key.enforced) continue;
          if (key.onDelete === "setDefault") explicit = true;
        } else {
          if (columns?.some((id) => write.assigned.has(id)) === false) continue;
          if (!key.enforced && !followsOnly(key)) continue;
          if (key.onUpdate !== "follow" && needsActions) explicit = true;
        }
        const action = removed ? key.onDelete : key.onUpdate;
        if (action === "restrict" || action === "noAction") {
          asked.add(child.id);
          continue;
        }
        const next: TriggerEvent = removed && action === "cascade" ? "delete" : "update";
        const edge = `${String(key.id)}:${next}`;
        // A cycle of foreign keys: how often a row is written depends on the data.
        if (seen.has(edge)) rowByRow();
        seen.add(edge);
        writes.push({
          tableId: child.id,
          event: next,
          assigned: changed(child, key.columnIds),
          key,
          action,
        });
      }
  }
  return { writes, asked, explicit };
}

/** Assigned columns with the generated ones, which any assignment may move. */
function changed(table: TableDef, assigned: readonly number[]): ReadonlySet<number> {
  return new Set([
    ...assigned,
    ...table.columns.filter((column) => column.generatedSql !== null).map((column) => column.id),
  ]);
}

/** The triggers of one write: BEFORE then AFTER, each by name (UTF-8 order), then id. */
function firing(catalog: CatalogView, write: Write): TriggerDef[] {
  return catalog.triggers
    .filter((trigger) => trigger.tableId === write.tableId && trigger.event === write.event)
    .sort(
      (a, b) =>
        Number(a.timing === "after") - Number(b.timing === "after") ||
        compareNames(a.name, b.name) ||
        a.id - b.id,
    );
}

function compareNames(a: string, b: string): number {
  const left = Array.from(a, (char) => char.codePointAt(0) ?? 0);
  const right = Array.from(b, (char) => char.codePointAt(0) ?? 0);
  for (let i = 0; i < Math.min(left.length, right.length); i++) {
    const order = (left[i] ?? 0) - (right[i] ?? 0);
    if (order !== 0) return order;
  }
  return left.length - right.length;
}

function eventBatch(
  source: TriggerBatchSource,
  write: Write,
  triggers: readonly TriggerDef[],
  rootId: number,
  written: ReadonlySet<number>,
  targets: ReadonlyMap<number, string>,
): EventBatch {
  const { catalog } = source;
  const table = tableOf(catalog, write.tableId);
  const bodies = triggers.flatMap((trigger) =>
    trigger.statements.map((body) => ({ body, timing: trigger.timing })),
  );
  const idsOf = (side: TriggerBinding["source"]): number[] => [
    ...new Set(
      bodies.flatMap(({ body }) =>
        body.bindings.filter((binding) => binding.source === side).map(({ columnId }) => columnId),
      ),
    ),
  ];
  const old = idsOf("old");
  const next = idsOf("new");
  const typeOf = (id: number): PhysicalType =>
    table.columns.find((column) => column.id === id)?.type ?? rowByRow();
  const types = [...old.map(typeOf), ...next.map(typeOf)];
  const eventColumn = (binding: TriggerBinding): ScalarExpr => {
    const side = binding.source === "old" ? old : next;
    const index = side.indexOf(binding.columnId) + (binding.source === "old" ? 0 : old.length);
    return { op: "column", index, type: typeOf(binding.columnId) };
  };
  const byTarget = new Map<
    number,
    Array<{ readonly body: TriggerBody; readonly plan: PhysicalPlan }>
  >();
  for (const { body, timing } of bodies) {
    // A BEFORE trigger fires before generated columns have their values.
    if (
      timing === "before" &&
      body.bindings.some(
        ({ source: side, columnId }) =>
          side === "new" &&
          table.columns.some((column) => column.id === columnId && column.generatedSql !== null),
      )
    )
      rowByRow();
    const target = tableOf(catalog, body.targetTableId);
    if (
      target.columns.some((column) => column.generatedSql !== null) ||
      catalog.triggers.some(({ tableId, event }) => tableId === target.id && event === body.kind)
    )
      rowByRow();
    if (body.kind !== "update" && referenced(catalog, target.id)) rowByRow();
    if (body.kind !== "update")
      for (const key of target.foreignKeys) {
        const parent = key.parentTableId;
        const settled =
          body.kind === "insert" &&
          // Every row of the statement is written before the first AFTER trigger fires.
          ((parent === rootId && timing === "after") ||
            // Bodies that only update cannot move a key (`keyedTarget`).
            (targets.has(parent) &&
              !catalog.triggers.some((trigger) =>
                trigger.statements.some(
                  (other) => other.targetTableId === parent && other.kind !== "update",
                ),
              )));
        if (key.enforced && (written.has(parent) || targets.has(parent)) && !settled) rowByRow();
      }
    const plan = source.lower(body) ?? rowByRow();
    const list = byTarget.get(target.id);
    if (list === undefined) byTarget.set(target.id, [{ body, plan }]);
    else list.push({ body, plan });
  }
  return {
    tableId: write.tableId,
    event: write.event,
    old,
    next,
    types,
    targets: [...byTarget].map(([id, list]) => {
      const target = tableOf(catalog, id);
      return list.every(({ body }) => body.kind === "insert")
        ? insertTarget(
            target,
            list.flatMap(({ body, plan }) =>
              insertTuples(target, body, plan, parameterOf(body, plan, eventColumn)),
            ),
          )
        : keyedTarget(source, target, list, types.length, eventColumn);
    }),
  };
}

function referenced(catalog: CatalogView, tableId: number): boolean {
  return catalog.tables.some((table) =>
    table.foreignKeys.some((key) => key.parentTableId === tableId),
  );
}

/** Whether `expr` is a sequence's next value and nothing else. */
function plainNextval(expr: ScalarExpr): boolean {
  if (expr.op === "cast") return plainNextval(expr.input);
  return expr.op === "call" && expr.fn === "nextval";
}

function insertTarget(table: TableDef, tuples: ReadonlyArray<readonly ScalarExpr[]>): InsertTarget {
  const ordered = new Set<number>();
  for (const cells of tuples) {
    if (tuples.length > 1)
      for (const [at, cell] of cells.entries()) if (sequenceCalls(cell).length > 0) ordered.add(at);
  }
  // A typed schema's identity column follows the values written into it (`autoIncrement`), which a
  // batch does once for all its rows: right where the rows bring all their values or none.
  for (const [at, column] of table.columns.entries()) {
    if (column.autoIncrement !== true) continue;
    const cells = tuples.map((tuple) => tuple[at] ?? rowByRow());
    if (!cells.every(plainNextval) && cells.some((cell) => sequenceCalls(cell).length > 0))
      rowByRow();
  }
  return { kind: "insert", table, tuples, ordered };
}

/** What stands for a parameter of a body's plan. */
type Parameter = (slot: number, type: PhysicalType) => ScalarExpr;

/** Replaces columns and parameters; every other node is kept. */
export function rebind(
  expr: ScalarExpr,
  column: (index: number, type: PhysicalType) => ScalarExpr,
  param: Parameter,
): ScalarExpr {
  const map = (inner: ScalarExpr): ScalarExpr => rebind(inner, column, param);
  switch (expr.op) {
    case "column":
      return column(expr.index, expr.type);
    case "param": {
      const bound = param(expr.slot, expr.type);
      return samePhysicalType(bound.type, expr.type) ? bound : rowByRow();
    }
    case "literal":
      return expr;
    case "cast":
      return { ...expr, input: map(expr.input) };
    case "call":
      return { ...expr, args: expr.args.map(map) };
    case "and":
    case "or":
      return { ...expr, args: expr.args.map(map) };
    case "compare":
    case "distinctFrom":
      return { ...expr, left: map(expr.left), right: map(expr.right) };
    case "not":
    case "isNull":
      return { ...expr, arg: map(expr.arg) };
    case "like":
      return { ...expr, arg: map(expr.arg), pattern: map(expr.pattern) };
    case "inList":
      return { ...expr, arg: map(expr.arg), list: expr.list.map(map) };
    case "case":
      return {
        ...expr,
        branches: expr.branches.map(({ when, then }) => ({ when: map(when), then: map(then) })),
        otherwise: expr.otherwise === null ? null : map(expr.otherwise),
      };
  }
}

function modifyOf(body: TriggerBody, plan: PhysicalPlan): Modify {
  const { root } = plan;
  if (
    root.op !== "modify" ||
    root.kind !== body.kind ||
    plan.placeholderCount !== body.bindings.length
  )
    rowByRow();
  return root;
}

function parameterOf(
  body: TriggerBody,
  plan: PhysicalPlan,
  eventColumn: (binding: TriggerBinding) => ScalarExpr,
): (slot: number) => ScalarExpr {
  return (slot) => {
    const type = plan.parameters[slot] ?? rowByRow();
    if (slot === plan.clockSlot) return { op: "param", slot: 0, type };
    return eventColumn(body.bindings[slot] ?? rowByRow());
  };
}

/** One value per table column, for each row an INSERT body's plan inserts. */
function insertTuples(
  table: TableDef,
  body: TriggerBody,
  plan: PhysicalPlan,
  param: Parameter,
): Array<readonly ScalarExpr[]> {
  const { input } = modifyOf(body, plan);
  const none = (): never => rowByRow();
  const values = input.op === "project" ? input.input : input;
  if (values.op !== "values" || values.chunks !== undefined) rowByRow();
  return values.rows.map((row) => {
    const tuple = row.map((expr) => rebind(expr, none, param));
    // A value read twice would be computed twice.
    const taken = new Set<number>();
    const cell = (index: number): ScalarExpr => {
      const value = tuple[index] ?? rowByRow();
      if (taken.has(index) && callsVolatile(value)) rowByRow();
      taken.add(index);
      return value;
    };
    const cells =
      input.op === "project" ? input.exprs.map((expr) => rebind(expr, cell, param)) : tuple;
    if (cells.length !== table.columns.length) rowByRow();
    // Two calls for one row: which comes first is the query's to say.
    const sequences = cells.flatMap((value) => sequenceCalls(value).map(({ id }) => id));
    if (new Set(sequences).size < sequences.length) rowByRow();
    return cells;
  });
}

export type BodyRows =
  { readonly kind: "insert"; readonly tuples: ReadonlyArray<readonly ScalarExpr[]> } | Located;

/**
 * What one firing of `body` writes, over its plan's own parameters: rows of values, or rows found
 * through one index. Null where the body needs a query.
 */
export function bodyRows(table: TableDef, body: TriggerBody, plan: PhysicalPlan): BodyRows | null {
  const param: Parameter = (slot, type) =>
    slot < plan.placeholderCount || slot === plan.clockSlot
      ? { op: "param", slot, type }
      : rowByRow();
  try {
    // A sequence's values are the query's to hand out unless nothing can go wrong after it.
    if (body.kind !== "insert") {
      const located = locate(table, body, plan, 0, param);
      return sequenceCalls(located.outputs).length > 0 ? null : located;
    }
    const tuples = insertTuples(table, body, plan, param);
    return tuples.flat().every((cell) => plainNextval(cell) || sequenceCalls(cell).length === 0)
      ? { kind: "insert", tuples }
      : null;
  } catch (error) {
    if (error instanceof RowByRow) return null;
    throw error;
  }
}

function conjuncts(expr: ScalarExpr): readonly ScalarExpr[] {
  return expr.op === "and" ? expr.args.flatMap(conjuncts) : [expr];
}

function conjunction(parts: readonly ScalarExpr[]): ScalarExpr | null {
  const [first] = parts;
  if (first === undefined) return null;
  return parts.length === 1 ? first : { op: "and", args: parts, type: { kind: "bool" } };
}

export function columnsOf(expr: ScalarExpr, out: Set<number>): Set<number> {
  rebind(
    expr,
    (index) => {
      out.add(index);
      return expr;
    },
    (slot, type) => ({ op: "param", slot, type }),
  );
  return out;
}

/** One body's plan, over [`width` event columns, then every column of its target by position]. */
interface Located {
  readonly kind: "update" | "delete";
  readonly index: IndexDef;
  readonly keys: ReadonlyArray<readonly ScalarExpr[]>;
  /** The part of WHERE that reads the event alone: it is settled before any target is looked up. */
  readonly eventFilter: ScalarExpr | null;
  readonly filter: ScalarExpr | null;
  /** What the plan computes for each row beside its locator: the assigned columns' values first. */
  readonly outputs: readonly ScalarExpr[];
}

const BYTE_COLLATIONS: ReadonlyArray<string | null> = [null, "C", "POSIX", "default", "ucs_basic"];

/**
 * The index a table scan's conditions fix completely, each of its columns equal to a value of the
 * event. Planning keeps the scan where a condition beside the key may raise an error; here the
 * other conditions are asked of the matching rows alone, as PostgreSQL's index scan asks them.
 */
function equalityLookup(
  table: TableDef,
  conditions: readonly ScalarExpr[],
  width: number,
): Pick<Located, "index" | "keys"> & { readonly filters: readonly ScalarExpr[] } {
  const byColumn = new Map<number, { readonly key: ScalarExpr; readonly condition: ScalarExpr }>();
  for (const condition of conditions) {
    if (condition.op !== "compare" || condition.cmp !== "=") continue;
    if (!BYTE_COLLATIONS.includes(condition.collation)) continue;
    for (const [tested, key] of [
      [condition.left, condition.right],
      [condition.right, condition.left],
    ] as const) {
      if (tested.op !== "column" || tested.index < width || !eventOnly(key, width)) continue;
      const id = table.columns[tested.index - width]?.id ?? rowByRow();
      if (samePhysicalType(tested.type, key.type) && !byColumn.has(id))
        byColumn.set(id, { key, condition });
    }
  }
  const usable = table.indexes.filter(
    (index) => index.invalid !== true && index.columnIds.every((id) => byColumn.has(id)),
  );
  const index = usable.find(({ unique }) => unique) ?? usable[0] ?? rowByRow();
  const used = index.columnIds.map((id) => byColumn.get(id) ?? rowByRow());
  return {
    index,
    keys: [used.map(({ key }) => key)],
    filters: conditions.filter((part) => !used.some(({ condition }) => condition === part)),
  };
}

function eventOnly(expr: ScalarExpr, width: number): boolean {
  return [...columnsOf(expr, new Set())].every((at) => at < width);
}

/** The rows an UPDATE or DELETE body's plan finds through one index, and what it computes there. */
function locate(
  table: TableDef,
  body: TriggerBody,
  plan: PhysicalPlan,
  width: number,
  param: Parameter,
): Located {
  const root = modifyOf(body, plan);
  const { input } = root;
  if (input.op !== "project" || root.kind === "insert") rowByRow();
  const predicates: ScalarExpr[] = [];
  let { exprs, input: from } = input;
  // Generated columns, and expressions the body uses twice, take a second step.
  while (from.op === "project") {
    const inner = from.exprs;
    if (callsVolatile(inner)) rowByRow();
    exprs = exprs.map((expr) =>
      rebind(
        expr,
        (at) => inner[at] ?? rowByRow(),
        (slot, type) => ({ op: "param", slot, type }),
      ),
    );
    from = from.input;
  }
  while (from.op === "filter") {
    predicates.unshift(from.predicate);
    from = from.input;
  }
  if ((from.op !== "keyLookup" && from.op !== "scan") || from.emitLocator !== true) rowByRow();
  const read = from;
  const column = (at: number): ScalarExpr => {
    const position = table.columns.findIndex(({ id }) => id === read.columns[at]);
    const found = table.columns[position] ?? rowByRow();
    return { op: "column", index: width + position, type: found.type };
  };
  const none = (): never => rowByRow();
  const [locator] = exprs;
  if (locator?.op !== "column" || locator.index !== read.columns.length) rowByRow();
  if (read.op === "scan" && read.filter !== null) predicates.unshift(read.filter);
  const conditions = predicates.flatMap(conjuncts).map((part) => rebind(part, column, param));
  const { index, keys, filters } =
    read.op === "scan"
      ? equalityLookup(table, conditions, width)
      : {
          index: table.indexes.find(({ id }) => id === read.indexId) ?? rowByRow(),
          keys: read.keys.map((key) => key.map((part) => rebind(part, none, param))),
          filters: conditions,
        };
  if (
    (read.op === "keyLookup" && (keys.length === 0 || read.arrayKeys !== undefined)) ||
    keys.some((key) => key.length !== index.columnIds.length) ||
    index.invalid === true ||
    callsVolatile([keys, filters])
  )
    rowByRow();
  return {
    kind: root.kind === "delete" ? "delete" : "update",
    index,
    keys,
    eventFilter: conjunction(filters.filter((part) => eventOnly(part, width))),
    filter: conjunction(filters.filter((part) => !eventOnly(part, width))),
    outputs: exprs.slice(1).map((expr) => rebind(expr, column, param)),
  };
}

function keyedTarget(
  source: TriggerBatchSource,
  table: TableDef,
  bodies: ReadonlyArray<{ readonly body: TriggerBody; readonly plan: PhysicalPlan }>,
  width: number,
  eventColumn: (binding: TriggerBinding) => ScalarExpr,
): KeyedTarget {
  if (bodies.some(({ body }) => body.kind === "insert")) rowByRow();
  const located = bodies.map(({ body, plan }) => {
    const { root } = plan;
    const found = locate(table, body, plan, width, parameterOf(body, plan, eventColumn));
    const values = new Map<number, ScalarExpr>();
    if (root.op === "modify")
      for (const [k, id] of root.assigned.entries()) values.set(id, found.outputs[k] ?? rowByRow());
    return { ...found, values };
  });
  const assigned = new Set(located.flatMap(({ values }) => [...values.keys()]));
  const keyColumns = [
    ...table.indexes.filter((index) => index.unique).flatMap((index) => index.columnIds),
    ...located.flatMap(({ index }) => index.columnIds),
    ...table.foreignKeys.flatMap((key) => key.columnIds),
    ...source.catalog.tables.flatMap((other) =>
      other.foreignKeys
        .filter((key) => key.parentTableId === table.id)
        .flatMap(
          (key) => table.indexes.find((index) => index.id === key.parentIndexId)?.columnIds ?? [],
        ),
    ),
  ];
  if (
    keyColumns.some((id) => assigned.has(id)) ||
    table.columns.some((column) => assigned.has(column.id) && column.allowedValues !== undefined)
  )
    rowByRow();
  const rules = table.checks.length === 0 ? undefined : tableRuleProgram(source.rules(table.id));
  if (rules === undefined && table.checks.length > 0) rowByRow();
  const checks = (rules?.checks ?? []).map(({ condition }) =>
    rebind(
      condition,
      (index) => ({
        op: "column",
        index: width + index,
        type: table.columns[index]?.type ?? rowByRow(),
      }),
      () => rowByRow(),
    ),
  );
  // Only the columns some expression reads are fetched and kept.
  const reads = new Set<number>();
  for (const { filter, values } of located)
    for (const expr of [...(filter === null ? [] : [filter]), ...values.values()])
      columnsOf(expr, reads);
  for (const check of checks) columnsOf(check, reads);
  const state = table.columns.filter(({ id }) => assigned.has(id)).map(({ id }) => id);
  const fixed = table.columns
    .filter(({ id }, position) => !assigned.has(id) && reads.has(width + position))
    .map(({ id }) => id);
  const place = [...fixed, ...state];
  const eventTypes = new Map<number, PhysicalType>();
  for (const { body } of bodies)
    for (const binding of body.bindings) {
      const column = eventColumn(binding);
      if (column.op === "column") eventTypes.set(column.index, column.type);
    }
  const eventColumnAt = (index: number): ScalarExpr => ({
    op: "column",
    index,
    type: eventTypes.get(index) ?? rowByRow(),
  });
  const compact = (expr: ScalarExpr): ScalarExpr =>
    rebind(
      expr,
      (index) => {
        const type = table.columns[index - width]?.type;
        if (type === undefined) return eventColumnAt(index);
        const id = table.columns[index - width]?.id ?? -1;
        return { op: "column", index: width + place.indexOf(id), type };
      },
      (slot, type) => ({ op: "param", slot, type }),
    );
  return {
    kind: "keyed",
    table,
    fixed,
    state,
    checks: checks.map(compact),
    bodies: located.map(({ kind, index, keys, eventFilter, filter, values }) => ({
      kind,
      index,
      keys,
      eventFilter,
      filter: filter === null ? null : compact(filter),
      values: state.map((id) => {
        const value = values.get(id);
        return value === undefined ? null : compact(value);
      }),
    })),
  };
}
