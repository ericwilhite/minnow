/**
 * The row triggers of a statement whose own writer writes one row at a time (exec/row-hooks.ts):
 * which statements they serve, and the bodies they run. MERGE, ON CONFLICT and RETURNING have no
 * other way where batches cannot serve them; any other statement takes it where it can, for
 * native-command.ts costs several times as much a row.
 *
 * The rows a body writes are computed directly (body-rows.ts) or by an ordinary query over the
 * statement's own view. A body fires no triggers itself, so a statement qualifies only where
 * nothing its bodies or its foreign-key actions write has any (`rowHookTables`).
 *
 * A body is a statement of its own: its foreign keys act and are checked as it ends. Those of the
 * statement's rows wait until every row is written and have their turn among the AFTER triggers,
 * row by row, by name (`REFERENTIAL_TRIGGER`). What a turn's own writes call for waits behind all
 * that waits already, as in PostgreSQL's one queue of a statement's AFTER triggers.
 */
import { updateAction, type CatalogView, type TableDef } from "../access/catalog.js";
import type { Snapshot } from "../access/snapshot.js";
import type { TriggerBody, TriggerDef, TriggerEvent } from "../access/trigger-def.js";
import { UnsupportedPlanError } from "../exec/errors.js";
import { statementRuleReach } from "../exec/statement-reach.js";
import type { Execution } from "../exec/executor.js";
import { bindParameter } from "../exec/parameters.js";
import {
  copyFixedSlot,
  flatOf,
  isValidSlot,
  setValidity,
  slotIndex,
  validAt,
} from "../exec/kernels/vectors.js";
import { completeWrite, followedRows, writeShape } from "../exec/modify-returning.js";
import type { RowTriggerHooks } from "../exec/row-hooks.js";
import { SORT_ROW_VIEW_BYTES } from "../exec/sort-row.js";
import type { StatementRules } from "../exec/statement-rules.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import { MemoryAdmissionError } from "../memory-values.js";
import type { Grant, MemoryGovernor } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import { allocateFlat, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import type { References, StatementImpl, Unchecked } from "../write/transaction.js";
import { SnapshotImpl } from "../write/view.js";
import { BodyRowsProgram, bodyRowsTuning, type BodyRowsRequest } from "./body-rows.js";
import { compareNames } from "./command-reach.js";
import { bodyMeetsMoves } from "./moving-references.js";
import { resultColumn } from "../lower/result.js";
import { frameByteLength, type FramePayload } from "../exec/result.js";
import { StreamDictionaries, type WireDictionary } from "./frame.js";
import type { WireValue } from "./protocol.js";
import { scalarValue } from "./result-values.js";
import { pauseIfDue } from "../task.js";
import { rowsMeetSequences, SHARED_SEQUENCE } from "./sequence-order.js";
import { FreeMemory } from "./trigger-batches.js";

type Modify = Extract<Rel, { op: "modify" }>;

interface Write {
  readonly tableId: number;
  readonly event: TriggerEvent;
  /** The columns an UPDATE assigns; null for every column. */
  readonly assigned: readonly number[] | null;
  /** A BEFORE trigger leads to it: the statement's own row is not written yet. */
  readonly early?: boolean | undefined;
}

/** What the statement itself may do to its table's rows. */
export function ownWrites({ tableId, kind, assigned, onConflict, merge }: Modify): Write[] {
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
 * row path runs (with `actions` the statement runs it itself). Null as well where nothing fires.
 */
export function rowHookTables(
  catalog: CatalogView,
  root: Modify,
  actions = false,
): readonly number[] | null {
  const own = ownWrites(root);
  const direct = catalog.triggers.filter(
    (trigger) =>
      trigger.tableId === root.tableId && own.some(({ event }) => event === trigger.event),
  );
  if (direct.length === 0 && !actions) return null;
  const caused: Write[] = direct.flatMap(({ timing, statements }) =>
    statements.map((body) => ({
      early: timing === "before",
      tableId: body.targetTableId,
      event: body.kind,
      assigned: body.kind === "update" ? body.assignedColumnIds : null,
    })),
  );
  const needsActions = (): boolean =>
    statementRuleReach(catalog, root.tableId, root).unsupportedReferentialActions;
  const tables = new Set<number>();
  const seen = new Set<string>();
  const pending = [...own, ...caused];
  for (let at = 0; at < pending.length; at++) {
    const write = pending[at];
    if (write === undefined) break;
    const { tableId, event, assigned, early } = write;
    if (
      at >= own.length &&
      catalog.triggers.some((trigger) => trigger.tableId === tableId && trigger.event === event)
    )
      return null;
    // PostgreSQL refuses to write a row that its own BEFORE trigger changed (27000).
    if (early === true && tableId === root.tableId && own.some((write) => write.event !== "insert"))
      return null;
    const key = `${String(early)}:${String(tableId)}:${event}:${assigned?.join(",") ?? ""}`;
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
        const assigns = (): void => {
          pending.push({
            tableId: child.id,
            event: "update",
            assigned: reference.columnIds,
            early,
          });
        };
        if (event === "delete") {
          if (!reference.enforced) continue;
          if (reference.onDelete === "setDefault" && !actions) return null;
          if (reference.onDelete === "cascade")
            pending.push({ tableId: child.id, event: "delete", assigned: null, early });
          else if (reference.onDelete === "setNull" || reference.onDelete === "setDefault")
            assigns();
          continue;
        }
        const index = table.indexes.find(({ id }) => id === reference.parentIndexId);
        if (index?.columnIds.some(moves) === false) continue;
        const action = updateAction(reference);
        if (action !== "follow" && !actions && needsActions()) return null;
        if (action !== "restrict" && action !== "noAction") assigns();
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

/** Tests send plain statements to native-command.ts. */
export const rowHooksTuning = { enabled: true };

/** PostgreSQL keeps foreign keys with triggers of names that start so, fired in name order. */
const REFERENTIAL_TRIGGER = "RI_ConstraintTrigger_";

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

/** The rows of a body's query. */
function* frameBatches(
  frames: readonly FramePayload[],
  types: readonly PhysicalType[],
): Generator<Batch> {
  const dictionaries = new StreamDictionaries();
  for (const payload of frames) {
    dictionaries.apply(payload);
    if (payload.rowCount === 0) continue;
    const columns = payload.columns.map((wire, index): Vector => {
      const type = types[index];
      if (!type) throw new TypeError("Missing trigger body input column type");
      const { form } = wire;
      if (form === "flat") return { ...wire, type };
      if (form === "constant") return { ...wire, type, value: { ...wire.value, type } };
      return materialize(dictionaries, wire, type);
    });
    yield { length: payload.rowCount, selection: null, columns };
  }
}

export interface RowTriggerOptions extends Omit<BodyRowsRequest, "signal"> {
  readonly plan: PhysicalPlan;
  readonly statement: StatementImpl;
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

const NOTHING_UNCHECKED: Unchecked = { suspects: 0, children: 0, parents: 0 };

const NO_REFERENCES: References = { parents: [], children: [], sorted: true };

/** What sorting the noted entries by row takes for each. */
const LEAVERS_FIRST_BYTES = 96;
/** What one noted AFTER body costs beside its values' text. */
const NOTED_BYTES = 96;
const NOTED_VALUE_BYTES = 40;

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
  const memory = new FreeMemory(governor.tryAdmit({ label, minimumBytes: base, spillable: true }));
  /** Waits for what is not free, beside all that the statement keeps, as its row reads do. */
  const take = async (bytes: number): Promise<void> => {
    if (memory.allocate(bytes)) return;
    const missing =
      bytes - (memory.grant === null ? 0 : memory.grant.held - memory.grant.allocated);
    const [credit] = await governor.admitGroup({
      label,
      grants: [{ label, minimumBytes: missing, spillable: true }],
      signal,
      holdings: () => statement.waitingHoldings(),
    });
    if (credit === undefined) throw new TypeError("Missing trigger row memory");
    memory.add(credit, governor);
    if (!memory.allocate(bytes)) throw new TypeError("Trigger row memory was not kept");
  };
  let ready = memory.allocate(base);
  // Per statement, per catalog view: the triggers that fire for one event and timing, in firing
  // order, and each body's plan. Every row fires the same bodies, so planning once per body
  // instead of once per row is the same plan. A statement whose catalog view changes (a sequence
  // step publishes a new view) plans again.
  let memoCatalog: CatalogView | null = null;
  const firingMemo = new Map<string, TriggerDef[]>();
  const loweredMemo = new Map<TriggerBody, PhysicalPlan>();
  /** Bodies whose rows need no query; null for one that does. */
  const programs = new Map<TriggerBody, BodyRowsProgram | null>();
  const closePrograms = (): void => {
    for (const program of programs.values()) program?.close();
    programs.clear();
  };
  const memoFor = (): void => {
    if (memoCatalog === statement.catalog) return;
    memoCatalog = statement.catalog;
    firingMemo.clear();
    loweredMemo.clear();
    closePrograms();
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
  /** The rows of a body's query, or null where only the query can tell. */
  const rowsOf = async (
    body: TriggerBody,
    plan: PhysicalPlan,
    values: readonly WireValue[],
    view: Snapshot,
  ): Promise<readonly Batch[] | null> => {
    if (!(view instanceof SnapshotImpl) || !bodyRowsTuning.enabled) return null;
    let program = programs.get(body);
    if (program === undefined) {
      program = BodyRowsProgram.compile(body, plan, view, memory, options);
      programs.set(body, program);
    }
    if (program === null) return null;
    let bound = 0;
    const charge: ByteCharge = {
      allocate: (bytes) => memory.allocate(bytes) && ((bound += bytes), true),
      free: (bytes) => {
        bound -= bytes;
        memory.free(bytes);
      },
    };
    try {
      const slots = plan.parameters
        .slice(0, values.length)
        .map((type, slot) => bindParameter(type, values[slot] ?? null, slot, charge));
      return await program.rows(slots, view);
    } catch (error) {
      if (error instanceof MemoryAdmissionError) return null;
      throw error;
    } finally {
      memory.free(bound);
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
    const unchecked = statement.unchecked();
    const ownView = statement.readOwn();
    const frames: FramePayload[] = [];
    let kept = 0;
    const outer = running;
    try {
      const rows = await rowsOf(body, plan, values, ownView);
      if (rows === null) {
        const exec = execute(
          {
            root: root.input,
            columns: root.input.output,
            parameters: plan.parameters,
            placeholderCount: plan.placeholderCount,
            clockSlot: plan.clockSlot,
            initPlans: plan.initPlans,
            ...(plan.ctePlans === undefined ? {} : { ctePlans: plan.ctePlans }),
            catalogVersion: plan.catalogVersion,
            volatile: plan.volatile,
          },
          values,
          ownView,
          () => outerGrants(),
        );
        running = exec;
        try {
          for (;;) {
            const frame = await exec.results.next();
            if (frame === null) break;
            // The query goes on only once its frames are given back, and the body writes only once
            // the query has ended: the rows are kept here until then.
            const bytes = frameByteLength(frame.payload);
            try {
              await take(bytes);
              kept += bytes;
              frames.push(structuredClone(frame.payload, { transfer: [...frame.transfer] }));
            } finally {
              frame.release();
            }
          }
          await exec.executed;
        } catch (error) {
          // It would wait for its rows to be taken, and keep what it holds.
          exec.cancel(error);
          await exec.settled?.();
          throw error;
        }
      }
      const writer = statement.table(body.targetTableId, {
        inputView: ownView,
        inBody: true,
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
      for (const batch of rows ?? frameBatches(frames, types)) {
        signal.throwIfAborted();
        let count = 0;
        if (ruled) {
          const one = { rows: new Uint16Array(1), count: 1 };
          for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
            signal.throwIfAborted();
            one.rows[0] = batch.selection?.rows[k] ?? k;
            const own = { ...batch, selection: one };
            count += await rules.writeOwn(written.id, generated, async (complete) => {
              const followed = await followedRows(writer, shape, own, root.assigned);
              const { columns } = await completeWrite(shape, own, complete, followed);
              return rules.withPrevalidated(written.id, async () =>
                writer[kind]({ ...own, columns }, null),
              );
            });
          }
        } else {
          const { columns } = await completeWrite(shape, batch, null, null);
          count = await writer[kind]({ ...batch, columns }, null);
        }
        if (count > 0 && kind !== "insert") statement.noteFtsMutation(written.id, kind);
      }
    } finally {
      memory.free(kept);
      ownView.release();
      running = outer;
    }
    await statement.settle(unchecked);
  };
  /** In turn: the bodies of AFTER triggers, and the foreign keys of written rows. */
  const noted: Array<
    { readonly body: TriggerBody; readonly values: readonly WireValue[] } | References
  > = [];
  const note = async (entry: (typeof noted)[number], bytes: number): Promise<void> => {
    if (!memory.allocate(bytes)) await take(bytes);
    noted.push(entry);
  };
  /** Where the entries of each written row start. */
  const starts: number[] = [];
  /** Sorts `noted` by row: one that left a key before the one that took it. */
  const leaversFirst = async (): Promise<void> => {
    const rows = starts.map((start, n) => noted.slice(start, starts[n + 1]));
    const bytes = LEAVERS_FIRST_BYTES * noted.length;
    await take(bytes);
    try {
      const references = rows.map(
        (entries) =>
          entries.find((entry): entry is References => !("body" in entry)) ?? NO_REFERENCES,
      );
      const order = await statement.leaversFirst(references);
      noted.length = 0;
      for (const place of order) for (const entry of rows[place] ?? []) noted.push(entry);
    } finally {
      memory.free(bytes);
    }
  };
  /** The foreign keys of the row just written wait for their turn. */
  const noteReferences = async (): Promise<void> => {
    const references = statement.takeReferences();
    if (references !== null) await note(references, NOTED_BYTES);
  };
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
      const pause = pauseIfDue({ signal });
      if (pause !== undefined) await pause;
      if (!ready) {
        await take(base);
        ready = true;
      }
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
    after: async (event, oldRow, newRow) => {
      let references = true;
      starts.push(noted.length);
      for (const { name, statements } of triggersFor(event, "after")) {
        if (references && compareNames(name, REFERENTIAL_TRIGGER) > 0) {
          references = false;
          await noteReferences();
        }
        for (const body of statements) {
          const values = body.bindings.map(({ source, columnId }) =>
            readBinding(table, source === "old" ? oldRow : newRow, columnId),
          );
          await note({ body, values }, notedBytes(values));
        }
      }
      if (references) await noteReferences();
    },
    flushAfter: async () => {
      // UNIQUE is not a trigger: every row met it before the first of these runs.
      await statement.settleUnique();
      // A row took a key before another one left it, which PostgreSQL refuses. Row by row, the
      // children of the first would go along with the second: only together each finds its own.
      let together = statement.unchecked().suspects > 0;
      // Where a body can meet the children, that would show: the rows then have their turns as if they
      // had been changed in an order that PostgreSQL accepts.
      if (together && bodyMeetsMoves(statement.catalog, ownWrites(target), planOf)) {
        await leaversFirst();
        together = false;
      }
      if (together) for (const entry of noted) if (!("body" in entry)) statement.putBack(entry);
      const inTurn = !together;
      if (inTurn)
        await statement.refuseCrossed(noted.flatMap((entry) => ("body" in entry ? [] : [entry])));
      // (The walk meets what the turns add.)
      for (const entry of noted) {
        const pause = pauseIfDue({ signal });
        if (pause !== undefined) await pause;
        if ("body" in entry) await runBody(entry.body, entry.values);
        else if (inTurn) {
          const called: References[] = [];
          await statement.turn(entry, (next) => called.push(next));
          for (const next of called) await note(next, NOTED_BYTES);
        } else if (together) {
          together = false;
          await statement.settle(NOTHING_UNCHECKED);
        }
      }
      noted.length = starts.length = 0;
    },
    get grants() {
      return memory.grant === null ? [] : [memory.grant];
    },
    within: (keeps) => {
      outerGrants = keeps;
    },
    bodyGrants: () => running?.callerHoldings?.().grants ?? [],
    close: () => {
      noted.length = starts.length = 0;
      closePrograms();
      memory.close();
    },
  };
}
