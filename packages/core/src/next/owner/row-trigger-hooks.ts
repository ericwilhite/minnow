/**
 * The row triggers of a statement that MERGE, ON CONFLICT or RETURNING writes one row at a time
 * (exec/row-hooks.ts): which statements they serve, and the bodies they run.
 *
 * A body runs as an ordinary query over the statement's own view, whose rows are then written. It
 * fires no triggers itself, so a statement qualifies only where nothing its bodies or its
 * foreign-key actions write has any (`rowHookTables`).
 *
 * Limit: the bodies' foreign keys are checked with the statement's, at its end. A row that one
 * body leaves without its parent, and a later one supplies, is refused by PostgreSQL only.
 * Where rows break another rule too, that error comes before the foreign key's.
 */
import type { CatalogView, TableDef } from "../access/catalog.js";
import type { Statement } from "../access/modify.js";
import type { Snapshot } from "../access/snapshot.js";
import type { TriggerBody, TriggerDef, TriggerEvent } from "../access/trigger-def.js";
import { UnsupportedPlanError } from "../exec/errors.js";
import type { Execution } from "../exec/executor.js";
import {
  copyFixedSlot,
  flatOf,
  isValidSlot,
  setValidity,
  slotIndex,
  validAt,
} from "../exec/kernels/vectors.js";
import { completeWrite, writeShape } from "../exec/modify-returning.js";
import type { RowTriggerHooks } from "../exec/row-hooks.js";
import { SORT_ROW_VIEW_BYTES } from "../exec/sort-row.js";
import type { StatementRules } from "../exec/statement-rules.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import { MemoryAdmissionError } from "../memory-values.js";
import type { Grant, MemoryGovernor } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import { allocateFlat, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import { compareNames } from "./command-reach.js";
import { resultColumn } from "../lower/result.js";
import type { ResultFrame } from "../exec/result.js";
import { StreamDictionaries, type WireDictionary } from "./frame.js";
import type { WireValue } from "./protocol.js";
import { scalarValue } from "./result-values.js";
import { rowsMeetSequences, SHARED_SEQUENCE } from "./sequence-order.js";

type Modify = Extract<Rel, { op: "modify" }>;

interface Write {
  readonly tableId: number;
  readonly event: TriggerEvent;
  /** The columns an UPDATE assigns; null for every column. */
  readonly assigned: readonly number[] | null;
}

/** What the statement itself may do to its table's rows. */
function ownWrites({ tableId, kind, assigned, onConflict, merge }: Modify): Write[] {
  const write = (event: TriggerEvent, columns: readonly number[] | null = null): Write => ({
    tableId,
    event,
    assigned: columns,
  });
  if (kind === "insert" || kind === "delete") return [write(kind)];
  if (kind === "update") return [write("update", assigned)];
  if (kind === "upsert")
    return onConflict?.action === "update"
      ? [
          write("insert"),
          write(
            "update",
            onConflict.assignments.map(({ column }) => column),
          ),
        ]
      : [write("insert")];
  return (merge?.actions ?? []).flatMap(({ action }) =>
    action.kind === "nothing"
      ? []
      : [write(action.kind, action.kind === "update" ? action.assigned : null)],
  );
}

/**
 * Every table the statement may write, or null where its triggers cannot run this way: something
 * its bodies or its foreign-key actions write has triggers too, or needs an action that only the
 * row path runs. Null as well where the table has no trigger for the statement.
 */
export function rowHookTables(catalog: CatalogView, root: Modify): readonly number[] | null {
  const own = ownWrites(root);
  const direct = catalog.triggers.filter(
    (trigger) =>
      trigger.tableId === root.tableId && own.some(({ event }) => event === trigger.event),
  );
  if (direct.length === 0) return null;
  // PostgreSQL checks a body's foreign keys as the body ends, before its row is there; this
  // statement checks them once, at its end.
  if (
    direct.some(
      ({ timing, event, statements }) =>
        timing === "before" &&
        event !== "delete" &&
        statements.some(
          (body) =>
            body.kind !== "delete" &&
            catalog
              .table(body.targetTableId)
              ?.foreignKeys.some(
                ({ enforced, parentTableId, columnIds }) =>
                  enforced &&
                  parentTableId === root.tableId &&
                  (body.kind === "insert" ||
                    columnIds.some((id) => body.assignedColumnIds.includes(id))),
              ),
        ),
    )
  )
    return null;
  const caused: Write[] = direct.flatMap(({ statements }) =>
    statements.map((body) => ({
      tableId: body.targetTableId,
      event: body.kind,
      assigned: body.kind === "update" ? body.assignedColumnIds : null,
    })),
  );
  const tables = new Set<number>();
  const seen = new Set<string>();
  const pending = [...own, ...caused];
  for (let at = 0; at < pending.length; at++) {
    const write = pending[at];
    if (write === undefined) break;
    const { tableId, event, assigned } = write;
    if (
      at >= own.length &&
      catalog.triggers.some((trigger) => trigger.tableId === tableId && trigger.event === event)
    )
      return null;
    const key = `${String(tableId)}:${event}:${assigned?.join(",") ?? ""}`;
    if (seen.has(key)) continue;
    seen.add(key);
    tables.add(tableId);
    if (event === "insert") continue;
    const table = catalog.table(tableId);
    if (table === undefined) return null;
    const moves = (id: number): boolean =>
      assigned === null ||
      assigned.includes(id) ||
      table.columns.some((column) => column.id === id && column.generatedSql !== null);
    for (const child of catalog.tables)
      for (const reference of child.foreignKeys) {
        if (reference.parentTableId !== tableId) continue;
        if (event === "delete") {
          if (!reference.enforced) continue;
          if (reference.onDelete === "setDefault") return null;
          if (reference.onDelete === "cascade")
            pending.push({ tableId: child.id, event: "delete", assigned: null });
          else if (reference.onDelete === "setNull")
            pending.push({ tableId: child.id, event: "update", assigned: reference.columnIds });
          continue;
        }
        const index = table.indexes.find(({ id }) => id === reference.parentIndexId);
        if (index?.columnIds.some(moves) === false) continue;
        if (reference.onUpdate !== "follow" || !reference.enforced) return null;
        pending.push({ tableId: child.id, event: "update", assigned: reference.columnIds });
      }
  }
  return [...tables];
}

function readBinding(table: TableDef, row: readonly Vector[] | null, columnId: number): WireValue {
  if (row === null) return null;
  const position = table.columns.findIndex((c) => c.id === columnId);
  const col = table.columns[position];
  const vec = row[position];
  if (!col || !vec) return null;
  if (!isValidSlot(vec, 0)) return null;
  const flat = flatOf(vec);
  const slot = slotIndex(vec, 0);
  return scalarValue(
    resultColumn(
      { name: col.name, type: col.type, nullable: col.nullable },
      col.type.kind === "int64",
    ),
    flat.data,
    slot,
  );
}

/** A dictionary column of a result frame, written out. */
function materialize(
  dictionaries: StreamDictionaries,
  wire: WireDictionary,
  type: PhysicalType,
): FlatVector {
  const len = wire.length;
  let totalVarlen = 0;
  let isVarlen = false;
  for (let r = 0; r < len; r++) {
    if (!validAt(wire.validity, r)) continue;
    const { entries, index } = dictionaries.locate(wire.dictionary, wire.codes[r] ?? 0);
    if (!validAt(entries.validity, index)) continue;
    if (entries.data.layout === "varlen") {
      isVarlen = true;
      totalVarlen += (entries.data.offsets[index + 1] ?? 0) - (entries.data.offsets[index] ?? 0);
    }
  }
  const out = allocateFlat(type, len);
  out.length = len;
  if (isVarlen && out.data.layout === "varlen") {
    const bytes = new Uint8Array(totalVarlen);
    const offsets = new Int32Array(len + 1);
    const validity = new Uint32Array(Math.ceil(len / 32));
    let cursor = 0;
    let hasNull = false;
    for (let r = 0; r < len; r++) {
      offsets[r] = cursor;
      if (!validAt(wire.validity, r)) {
        hasNull = true;
        continue;
      }
      const { entries, index } = dictionaries.locate(wire.dictionary, wire.codes[r] ?? 0);
      if (!validAt(entries.validity, index) || entries.data.layout !== "varlen") {
        hasNull = true;
        continue;
      }
      const start = entries.data.offsets[index] ?? 0;
      const end = entries.data.offsets[index + 1] ?? start;
      bytes.set(entries.data.bytes.subarray(start, end), cursor);
      cursor += end - start;
      setValidity(validity, r, true);
    }
    offsets[len] = cursor;
    return {
      form: "flat",
      type,
      length: len,
      validity: hasNull ? validity : null,
      data: { layout: "varlen", offsets, bytes },
    };
  }
  const validity = new Uint32Array(Math.ceil(len / 32));
  let hasNull = false;
  for (let r = 0; r < len; r++) {
    if (!validAt(wire.validity, r)) {
      hasNull = true;
      continue;
    }
    const { entries, index } = dictionaries.locate(wire.dictionary, wire.codes[r] ?? 0);
    if (!validAt(entries.validity, index)) {
      hasNull = true;
      continue;
    }
    copyFixedSlot(entries.data, index, out.data, r);
    setValidity(validity, r, true);
  }
  return {
    form: "flat",
    type,
    length: len,
    validity: hasNull ? validity : null,
    data: out.data,
  };
}

export interface RowTriggerOptions {
  readonly plan: PhysicalPlan;
  readonly statement: Statement;
  /** The row rules of every table the statement and the bodies write. */
  readonly rules: StatementRules;
  readonly governor: MemoryGovernor;
  readonly label: string;
  readonly signal: AbortSignal;
  /** Plans a stored body. */
  lower(body: TriggerBody): PhysicalPlan;
  /** Runs a body's query over `view`, inside the statement that keeps `outerGrants` until it ends. */
  readonly execute: (
    plan: PhysicalPlan,
    values: readonly WireValue[],
    view: Snapshot,
    outerGrants: () => readonly Grant[],
  ) => Execution;
}

/** What one noted AFTER body costs beside its values' text. */
const NOTED_BYTES = 96;
const NOTED_VALUE_BYTES = 40;
const NOTED_GROWTH_BYTES = 64 << 10;

function notedBytes(values: readonly WireValue[]): number {
  let bytes = NOTED_BYTES;
  for (const value of values)
    bytes +=
      NOTED_VALUE_BYTES +
      (typeof value === "string"
        ? 2 * value.length
        : value instanceof Uint8Array
          ? value.byteLength
          : 0);
  return bytes;
}

export function rowTriggerHooks(options: RowTriggerOptions): RowTriggerHooks {
  const { plan: statementPlan, statement, rules, governor, label, signal, execute } = options;
  const { root: target } = statementPlan;
  if (target.op !== "modify") throw new TypeError("Row triggers need a modification");
  const { tableId } = target;
  const table = statement.catalog.table(tableId);
  if (!table) throw new TypeError("Missing trigger table");
  const generated = new Set(
    table.columns.filter((column) => column.generatedSql !== null).map(({ id }) => id),
  );
  // One row's OLD and NEW views; what AFTER bodies need later is added as it is noted.
  const base = 4096 + 2 * SORT_ROW_VIEW_BYTES * table.columns.length;
  let grant: Grant | null = governor.tryAdmit({ label, minimumBytes: base, spillable: true });
  if (grant?.allocate(base) !== true) {
    grant?.close();
    throw new MemoryAdmissionError(label, base, 0, "found no free memory for the trigger rows");
  }
  // Per statement, per catalog view: the triggers that fire for one event and timing, in firing
  // order, and each body's plan. Every row fires the same bodies, so planning once per body
  // instead of once per row is the same plan. A statement whose catalog view changes (a sequence
  // step publishes a new view) plans again.
  let memoCatalog: CatalogView | null = null;
  const firingMemo = new Map<string, TriggerDef[]>();
  const loweredMemo = new Map<TriggerBody, PhysicalPlan>();
  const memoFor = (): void => {
    if (memoCatalog === statement.catalog) return;
    memoCatalog = statement.catalog;
    firingMemo.clear();
    loweredMemo.clear();
  };
  const triggersFor = (event: TriggerEvent, timing: TriggerDef["timing"]): TriggerDef[] => {
    memoFor();
    const key = `${event}:${timing}`;
    let firing = firingMemo.get(key);
    if (firing === undefined) {
      firing = statement.catalog.triggers
        .filter((t) => t.tableId === tableId && t.event === event && t.timing === timing)
        .sort((a, b) => compareNames(a.name, b.name) || a.id - b.id);
      firingMemo.set(key, firing);
    }
    return firing;
  };
  const planOf = (body: TriggerBody): PhysicalPlan => {
    memoFor();
    let plan = loweredMemo.get(body);
    if (plan === undefined) {
      plan = options.lower(body);
      loweredMemo.set(body, plan);
    }
    return plan;
  };

  let running: Execution | null = null;
  let outerGrants: () => readonly Grant[] = () => [];
  const runBody = async (
    body: TriggerDef["statements"][number],
    values: readonly WireValue[],
  ): Promise<void> => {
    signal.throwIfAborted();
    const plan = planOf(body);
    const { root } = plan;
    if (
      root.op !== "modify" ||
      (root.kind !== "insert" && root.kind !== "update" && root.kind !== "delete")
    )
      throw new TypeError("Unsupported trigger body kind");
    const inputPlan: PhysicalPlan = {
      root: root.input,
      columns: root.input.output,
      parameters: plan.parameters,
      placeholderCount: plan.placeholderCount,
      clockSlot: plan.clockSlot,
      initPlans: plan.initPlans,
      ...(plan.ctePlans === undefined ? {} : { ctePlans: plan.ctePlans }),
      catalogVersion: plan.catalogVersion,
      volatile: plan.volatile,
    };
    const ownView = statement.readOwn();
    const frames: ResultFrame[] = [];
    const dictionaries = new StreamDictionaries();
    const outer = running;
    try {
      const exec = execute(inputPlan, values, ownView, () => outerGrants());
      running = exec;
      for (;;) {
        const frame = await exec.results.next();
        if (frame === null) break;
        frames.push(frame);
      }
      await exec.executed;
      const writer = statement.table(body.targetTableId, {
        inputView: ownView,
        assigned: root.assigned,
        onRepeat: root.onRepeat,
      });
      const { kind } = root;
      const written = statement.catalog.table(body.targetTableId);
      if (!written) throw new TypeError("Missing trigger body table");
      const shape = writeShape(root, written);
      const generated = root.deferGenerated === true;
      const ruled = kind !== "delete" && (generated || written.checks.length > 0);
      const types = root.input.output.map((c) => c.type);
      for (const frame of frames) {
        signal.throwIfAborted();
        dictionaries.apply(frame.payload);
        if (frame.payload.rowCount === 0) continue;
        const columns: Vector[] = frame.payload.columns.map((wire, index): Vector => {
          const type = types[index];
          if (!type) throw new TypeError("Missing trigger body input column type");
          if (wire.form === "flat") {
            return {
              form: "flat",
              type,
              length: wire.length,
              validity: wire.validity,
              data: wire.data,
            };
          }
          if (wire.form === "constant") {
            return {
              form: "constant",
              type,
              length: wire.length,
              value: {
                form: "flat",
                type,
                length: wire.value.length,
                validity: wire.value.validity,
                data: wire.value.data,
              },
            };
          }
          return materialize(dictionaries, wire, type);
        });
        const batch: Batch = {
          length: frame.payload.rowCount,
          selection: null,
          columns,
        };
        let count = 0;
        if (ruled) {
          const one = { rows: new Uint16Array(1), count: 1 };
          for (let row = 0; row < batch.length; row++) {
            signal.throwIfAborted();
            one.rows[0] = row;
            const own = { ...batch, selection: one };
            count += await rules.writeOwn(written.id, generated, async (complete) => {
              const { columns } = await completeWrite(shape, own, complete);
              return rules.withPrevalidated(written.id, async () =>
                writer[kind]({ ...own, columns }, null),
              );
            });
          }
        } else {
          const { columns } = await completeWrite(shape, batch, null);
          count = await writer[kind]({ ...batch, columns }, null);
        }
        if (count > 0 && kind !== "insert") statement.noteFtsMutation(written.id, kind);
      }
    } finally {
      for (const frame of frames) frame.release();
      ownView.release();
      running = outer;
    }
  };
  const noted: Array<{ readonly body: TriggerBody; readonly values: readonly WireValue[] }> = [];
  let rows = 0;
  return {
    row: () => {
      rows++;
      // The statement's input was computed for every row before the first BEFORE trigger runs.
      if (
        rows === 2 &&
        rowsMeetSequences(
          statementPlan,
          ownWrites(target).map(({ event }) => event),
          statement.catalog,
          planOf,
        )
      )
        throw new UnsupportedPlanError(SHARED_SEQUENCE);
    },
    before: async (event, oldRow, newRow) => {
      for (const { statements } of triggersFor(event, "before"))
        for (const body of statements)
          await runBody(
            body,
            body.bindings.map(({ source, columnId }) =>
              source === "old"
                ? readBinding(table, oldRow, columnId)
                : generated.has(columnId)
                  ? null // PostgreSQL: not computed before BEFORE triggers have run.
                  : readBinding(table, newRow, columnId),
            ),
          );
    },
    after: (event, oldRow, newRow) => {
      for (const { statements } of triggersFor(event, "after"))
        for (const body of statements) {
          const values = body.bindings.map(({ source, columnId }) =>
            readBinding(table, source === "old" ? oldRow : newRow, columnId),
          );
          const bytes = notedBytes(values);
          if (grant === null) throw new TypeError("Closed trigger rows");
          if (
            !grant.allocate(bytes) &&
            !(
              (grant.tryGrow(Math.max(bytes, NOTED_GROWTH_BYTES)) || grant.tryGrow(bytes)) &&
              grant.allocate(bytes)
            )
          )
            throw new MemoryAdmissionError(
              label,
              grant.held + bytes,
              grant.held,
              "found no free memory for the rows of its AFTER triggers",
            );
          noted.push({ body, values });
        }
    },
    flushAfter: async () => {
      for (const { body, values } of noted) await runBody(body, values);
      noted.length = 0;
    },
    get grants() {
      return grant === null ? [] : [grant];
    },
    within: (keeps) => {
      outerGrants = keeps;
    },
    bodyGrants: () => running?.callerHoldings?.().grants ?? [],
    close: () => {
      noted.length = 0;
      if (grant === null) return;
      if (grant.allocated > 0) grant.free(grant.allocated);
      grant.close();
      grant = null;
    },
  };
}
