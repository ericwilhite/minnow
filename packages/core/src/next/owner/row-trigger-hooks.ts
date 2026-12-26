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
import type { SequenceAccess } from "../access/write-path.js";
import { UnsupportedPlanError } from "../exec/errors.js";
import type { Execution, SequenceSession } from "../exec/executor.js";
import {
  copyFixedSlot,
  flatOf,
  isValidSlot,
  setValidity,
  slotIndex,
  validAt,
} from "../exec/kernels/vectors.js";
import { completeWrite, writeShape } from "../exec/modify-returning.js";
import { bindParameter } from "../exec/parameters.js";
import type { RowTriggerHooks } from "../exec/row-hooks.js";
import { SORT_ROW_VIEW_BYTES } from "../exec/sort-row.js";
import type { StatementRules } from "../exec/statement-rules.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import { MemoryAdmissionError } from "../memory-values.js";
import type { Grant, MemoryGovernor } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import { pauseIfDue } from "../task.js";
import type { ByteCharge } from "../vector/varlen.js";
import { allocateFlat, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import { StatementImpl } from "../write/transaction.js";
import { compareNames } from "./command-reach.js";
import { DirectTriggerBody } from "./direct-trigger-body.js";
import { resultColumn, type ResultColumn } from "../lower/result.js";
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

interface PrecomputedBinding {
  readonly source: "old" | "new";
  readonly position: number;
  readonly isGenerated: boolean;
  readonly resultCol: ResultColumn | null;
  readonly nullVec: FlatVector;
  readonly reusableVec: FlatVector | null;
}

function readPrecomputedBinding(
  binding: PrecomputedBinding,
  row: readonly Vector[] | null,
): WireValue {
  if (row === null || binding.position < 0 || binding.resultCol === null) return null;
  const vec = row[binding.position];
  if (!vec || !isValidSlot(vec, 0)) return null;
  const flat = flatOf(vec);
  const slot = slotIndex(vec, 0);
  return scalarValue(binding.resultCol, flat.data, slot);
}

function oneRowNullVector(type: PhysicalType): FlatVector {
  const vec = allocateFlat(type, 1);
  vec.length = 1;
  vec.validity = new Uint32Array(1);
  return vec;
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
  readonly statementTime?: bigint;
  readonly sequences?: SequenceAccess | null;
  readonly sequenceSession?: SequenceSession | null;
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
  // order, each body's plan, cached inputPlan (so executor.prepare hits WeakMap), precomputed
  // bindings, and optional compiled direct executor. A statement whose catalog view changes plans
  // again.
  let memoCatalog: CatalogView | null = null;
  const firingMemo = new Map<string, TriggerDef[]>();
  const loweredMemo = new Map<TriggerBody, PhysicalPlan>();
  const inputPlanMemo = new Map<TriggerBody, PhysicalPlan>();
  const bindingsMemo = new Map<TriggerBody, readonly PrecomputedBinding[]>();
  const directMemo = new Map<TriggerBody, DirectTriggerBody | null>();
  const targetColumnIdsMemo = new Map<number, readonly number[]>();
  const insertWriterMemo = new Map<number, ReturnType<Statement["table"]>>();
  const directCharge: ByteCharge = {
    allocate(bytes: number): boolean {
      if (grant === null) return false;
      const missing = bytes - (grant.held - grant.allocated);
      if (
        missing > 0 &&
        !grant.tryGrow(Math.max(missing, NOTED_GROWTH_BYTES)) &&
        !grant.tryGrow(missing)
      )
        return false;
      return grant.allocate(bytes);
    },
    free(bytes: number): void {
      grant?.free(bytes);
    },
  };
  const closeDirects = (): void => {
    for (const direct of directMemo.values()) direct?.close();
    directMemo.clear();
  };
  const memoFor = (): void => {
    if (memoCatalog === statement.catalog) return;
    memoCatalog = statement.catalog;
    firingMemo.clear();
    loweredMemo.clear();
    inputPlanMemo.clear();
    bindingsMemo.clear();
    targetColumnIdsMemo.clear();
    insertWriterMemo.clear();
    closeDirects();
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
  const inputPlanOf = (body: TriggerBody, plan: PhysicalPlan, root: Modify): PhysicalPlan => {
    let cached = inputPlanMemo.get(body);
    if (cached === undefined) {
      cached = {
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
      inputPlanMemo.set(body, cached);
    }
    return cached;
  };
  const bindingsOf = (body: TriggerBody): readonly PrecomputedBinding[] => {
    memoFor();
    let list = bindingsMemo.get(body);
    if (list === undefined) {
      list = body.bindings.map(({ source, columnId, type }) => {
        const position = table.columns.findIndex((c) => c.id === columnId);
        const col = table.columns[position];
        return {
          source,
          position,
          isGenerated: generated.has(columnId),
          resultCol:
            col === undefined
              ? null
              : resultColumn(
                  { name: col.name, type: col.type, nullable: col.nullable },
                  col.type.kind === "int64",
                ),
          nullVec: oneRowNullVector(type),
          reusableVec:
            type.kind === "int32" || type.kind === "float64" || type.kind === "bool"
              ? (() => {
                  const v = allocateFlat(type, 1);
                  v.length = 1;
                  return v;
                })()
              : null,
        };
      });
      bindingsMemo.set(body, list);
    }
    return list;
  };
  const directOf = (body: TriggerBody): DirectTriggerBody | null => {
    memoFor();
    if (!(statement instanceof StatementImpl)) return null;
    let cached = directMemo.get(body);
    if (cached === undefined) {
      const plan = planOf(body);
      try {
        cached = DirectTriggerBody.compile(body, plan, statement.catalog, {
          charge: directCharge,
          statementTime: options.statementTime ?? 0n,
          sequences: options.sequences ?? null,
          sequenceSession: options.sequenceSession ?? null,
          signal,
        });
      } catch {
        cached = null;
      }
      directMemo.set(body, cached);
    }
    return cached;
  };
  const targetColumnIdsOf = (written: TableDef): readonly number[] => {
    let ids = targetColumnIdsMemo.get(written.id);
    if (ids === undefined) {
      ids = written.columns.map((c) => c.id);
      targetColumnIdsMemo.set(written.id, ids);
    }
    return ids;
  };
  const locatorBuffer = new Float64Array(1);
  const oneSelection = { rows: new Uint16Array(1), count: 1 };

  let running: Execution | null = null;
  let outerGrants: () => readonly Grant[] = () => [];
  const runBodyDirect = async (
    body: TriggerDef["statements"][number],
    direct: DirectTriggerBody,
    bindingVectors: readonly Vector[],
  ): Promise<boolean> => {
    signal.throwIfAborted();
    if (!(statement instanceof StatementImpl)) return false;
    const plan = planOf(body);
    const { root } = plan;
    if (
      root.op !== "modify" ||
      (root.kind !== "insert" && root.kind !== "update" && root.kind !== "delete")
    )
      return false;
    const written = direct.target;
    const { kind } = root;
    const isDeferredGen = root.deferGenerated === true;
    const ruled = kind !== "delete" && (isDeferredGen || written.checks.length > 0);

    if (kind === "insert") {
      const outcome = await direct.evaluateInsert(bindingVectors);
      if (outcome.kind === "fallback") return false;
      try {
        if (outcome.terminal !== null && outcome.rows.length === 0) throw outcome.terminal;
        if (outcome.rows.length > 0) {
          let writer = insertWriterMemo.get(body.targetTableId);
          if (writer === undefined) {
            writer = statement.table(body.targetTableId, {
              assigned: root.assigned,
              onRepeat: root.onRepeat,
            });
            insertWriterMemo.set(body.targetTableId, writer);
          }
          const shape = ruled ? writeShape(root, written) : null;
          for (const rowCols of outcome.rows) {
            signal.throwIfAborted();
            const batch: Batch = { length: 1, selection: null, columns: rowCols };
            if (ruled && shape !== null) {
              await rules.writeOwn(written.id, isDeferredGen, async (complete) => {
                const { columns } = await completeWrite(shape, batch, complete);
                return rules.withPrevalidated(written.id, async () =>
                  writer.insert({ ...batch, columns }, null),
                );
              });
            } else {
              await writer.insert(batch, null);
            }
          }
        }
        if (outcome.terminal !== null) throw outcome.terminal;
      } finally {
        direct.retire();
      }
      return true;
    }

    // Keyed UPDATE / DELETE
    const ownView = statement.readOwn();
    try {
      const tableView = ownView.internalTable(written.id);
      const needFullOld = kind === "update";
      const outcome = await direct.evaluateKeyed(
        bindingVectors,
        tableView,
        async (tv, _locators, rowIds, read) => {
          const result =
            read === null
              ? statement.readRows(tv, rowIds)
              : statement.readRowColumns(tv, rowIds, read);
          return result instanceof Promise ? await result : result;
        },
        needFullOld,
      );
      if (outcome.kind === "fallback") return false;
      try {
        if (outcome.terminal !== null && outcome.matches.length === 0) throw outcome.terminal;
        if (outcome.matches.length > 0) {
          const writer = statement.table(body.targetTableId, {
            inputView: ownView,
            assigned: root.assigned,
            onRepeat: root.onRepeat,
          });
          const shape = ruled ? writeShape(root, written) : null;
          const colIds = needFullOld ? targetColumnIdsOf(written) : null;
          const locVec: FlatVector = {
            form: "flat",
            type: { kind: "locator", tableId: written.id },
            length: 1,
            validity: null,
            data: { layout: "f64", values: locatorBuffer },
          };
          let count = 0;
          for (const match of outcome.matches) {
            signal.throwIfAborted();
            locatorBuffer[0] = match.locator;
            const cols: Vector[] =
              kind === "update"
                ? ruled
                  ? [locVec, ...match.assignedValues, ...match.oldColumns]
                  : [locVec, ...match.assignedValues]
                : [locVec];
            const batch: Batch = { length: 1, selection: null, columns: cols };
            const knownOld =
              kind === "update" && colIds !== null
                ? { locator: match.locator, columnIds: colIds, values: match.oldColumns }
                : undefined;
            if (ruled && shape !== null) {
              oneSelection.rows[0] = 0;
              const own = { ...batch, selection: oneSelection };
              count += await rules.writeOwn(written.id, isDeferredGen, async (complete) => {
                const { columns } = await completeWrite(shape, own, complete);
                return rules.withPrevalidated(written.id, async () =>
                  writer.update({ ...own, columns }, null, knownOld),
                );
              });
            } else if (kind === "update") {
              count += await writer.update(batch, null, knownOld);
            } else {
              count += await writer.delete(batch, null);
            }
          }
          if (count > 0) statement.noteFtsMutation(written.id, kind);
        }
        if (outcome.terminal !== null) throw outcome.terminal;
      } finally {
        direct.retire();
      }
      return true;
    } finally {
      ownView.release();
    }
  };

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
    const inputPlan = inputPlanOf(body, plan, root);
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
        for (const body of statements) {
          const pre = bindingsOf(body);
          const direct = directOf(body);
          if (direct !== null) {
            const vecs = new Array<Vector>(pre.length);
            for (let i = 0; i < pre.length; i++) {
              const b = pre[i];
              if (b === undefined) break;
              if (b.source === "new" && b.isGenerated) {
                vecs[i] = b.nullVec;
              } else {
                const row = b.source === "old" ? oldRow : newRow;
                vecs[i] =
                  (row !== null && b.position >= 0 ? row[b.position] : undefined) ?? b.nullVec;
              }
            }
            if (await runBodyDirect(body, direct, vecs)) continue;
          }
          await runBody(
            body,
            pre.map((b) =>
              b.source === "new" && b.isGenerated
                ? null // PostgreSQL: not computed before BEFORE triggers have run.
                : readPrecomputedBinding(b, b.source === "old" ? oldRow : newRow),
            ),
          );
        }
    },
    after: (event, oldRow, newRow) => {
      for (const { statements } of triggersFor(event, "after"))
        for (const body of statements) {
          const pre = bindingsOf(body);
          const values = pre.map((b) =>
            readPrecomputedBinding(b, b.source === "old" ? oldRow : newRow),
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
      for (const { body, values } of noted) {
        const pause = pauseIfDue({ signal });
        if (pause !== undefined) await pause;
        const direct = directOf(body);
        if (direct !== null) {
          const pre = bindingsOf(body);
          let boundBytes = 0;
          const tempCharge: ByteCharge = {
            allocate(bytes: number): boolean {
              if (!directCharge.allocate(bytes)) return false;
              boundBytes += bytes;
              return true;
            },
            free(bytes: number): void {
              boundBytes -= bytes;
              directCharge.free(bytes);
            },
          };
          let handled = false;
          try {
            const vecs = new Array<Vector>(body.bindings.length);
            let ok = true;
            for (let i = 0; i < body.bindings.length; i++) {
              const binding = body.bindings[i];
              const meta = pre[i];
              if (binding === undefined || meta === undefined) {
                ok = false;
                break;
              }
              const val = values[i] ?? null;
              if (val === null) {
                vecs[i] = meta.nullVec;
              } else if (
                binding.type.kind === "int32" &&
                typeof val === "number" &&
                meta.reusableVec !== null
              ) {
                if (meta.reusableVec.data.layout === "i32") meta.reusableVec.data.values[0] = val;
                vecs[i] = meta.reusableVec;
              } else if (
                binding.type.kind === "float64" &&
                typeof val === "number" &&
                meta.reusableVec !== null
              ) {
                if (meta.reusableVec.data.layout === "f64") meta.reusableVec.data.values[0] = val;
                vecs[i] = meta.reusableVec;
              } else if (
                binding.type.kind === "bool" &&
                typeof val === "boolean" &&
                meta.reusableVec !== null
              ) {
                if (meta.reusableVec.data.layout === "bool")
                  meta.reusableVec.data.values[0] = val ? 1 : 0;
                vecs[i] = meta.reusableVec;
              } else {
                vecs[i] = bindParameter(binding.type, val, i, tempCharge);
              }
            }
            if (ok) handled = await runBodyDirect(body, direct, vecs);
          } finally {
            if (boundBytes > 0) directCharge.free(boundBytes);
          }
          if (handled) continue;
        }
        await runBody(body, values);
      }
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
      closeDirects();
      if (grant === null) return;
      if (grant.allocated > 0) grant.free(grant.allocated);
      grant.close();
      grant = null;
    },
  };
}
