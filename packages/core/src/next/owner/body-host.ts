/** Concrete non-ending trigger/body host. Whole raw input and complete OLD rows seal before
 * mutations. Directory packets contain scalar identities; only three frames are resident. */
import type { Snapshot } from "../access/snapshot.js";
import { ReadDeniedError } from "../access/space.js";
import { RepeatedTargetError, type CardinalityViolationError } from "../access/modify.js";
import type { CommandToken, NativeRowHooks, RowImageRef } from "../access/statement-command.js";
import type { PhysicalPlan } from "../ir/ir.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { BoundParameters, ExecuteRequest } from "../exec/executor.js";
import { PlanStaleError, UnsupportedPlanError, type ExecutionError } from "../exec/errors.js";
import { sortRowView } from "../exec/sort-row.js";
import {
  planCatalogCompatible,
  type TriggerBodyHost,
  type TriggerBodyInput,
} from "../exec/trigger-body.js";
import type { TriggerBody } from "../access/trigger-def.js";
import { PageBudgetError } from "../page/reader.js";
import { layoutOf } from "../types.js";
import { indexLimitViolation } from "../write/index-limits.js";
import type { NativePrimaryAdapter } from "../write/primary-command.js";
import { readRowColumns } from "../write/rows.js";
import { sourceSlot } from "../write/columns.js";
import type { StatementImpl } from "../write/transaction.js";
import type { SnapshotImpl, TableSnapshotImpl } from "../write/view.js";
import type { RegistryDirectory } from "./registry-directory.js";
import type { RegistryImages, RegistryImageLink, RegistryImagePatch } from "./registry-images.js";
import type { RegistryCommands } from "./registry-commands.js";
import type { NativePrefixImages } from "./prefix-images.js";
import type { NativeRows } from "./native-rows.js";
import type { RegistryTargets } from "./registry-targets.js";
import { PrepaidQueryGovernor, type PrepaidQueryScope } from "./prepaid-query.js";
import { nativePlanCatalogCompatible } from "./native-input.js";
import { DirectTriggerBody } from "./direct-trigger-body.js";
import { rowsMeetSequences, SHARED_SEQUENCE } from "./sequence-order.js";
import type { NativeBodyPrograms, NativeBodyProgram } from "./body-programs.js";
const INPUT = 12,
  ROW = 13;
interface Request {
  readonly command: CommandToken;
  readonly plan: PhysicalPlan;
  readonly body: TriggerBody | null;
  readonly inputView: Snapshot;
  readonly signal: AbortSignal;
}
interface Frame {
  input: number;
  command: CommandToken | null;
  program: NativeBodyProgram | null;
  view: SnapshotImpl | null;
  phase: "idle" | "source" | "sealed" | "apply" | "applied";
  tableId: number;
  schemaVersion: number;
  from: number;
  count: number;
  inlineOnly: boolean;
  inlineRowId: number | null;
  inlineImages: RowImageRef | null;
  inlineDirect: DirectTriggerBody | null;
  terminal: ExecutionError | CardinalityViolationError | null;
  readonly old: RegistryImageLink[];
  readonly next: RegistryImageLink[];
  readonly patches: RegistryImagePatch[];
}
export interface NativeBodyHostScope {
  readonly rootId: number;
  readonly frames: number;
  readonly programs: NativeBodyPrograms;
  readonly statement: StatementImpl;
  readonly commands: RegistryCommands;
  readonly images: RegistryImages;
  readonly directory: RegistryDirectory;
  readonly prefix: NativePrefixImages;
  readonly rows: NativeRows;
  readonly targets: RegistryTargets;
  readonly primary?: NativePrimaryAdapter;
  readonly charge: ByteCharge;
  readonly query: PrepaidQueryScope;
  readonly execution: Omit<
    ExecuteRequest,
    "snapshot" | "parameters" | "statement" | "signal" | "governor"
  >;
  readonly signal: AbortSignal;
  abortRoot(reason: unknown): void;
  checkpoint(): Promise<void> | void;
  releaseIdleStep(): void;
}
export function nativeBodyHostBytes(columns: number, frames: number): number {
  if (
    !Number.isSafeInteger(columns) ||
    columns < 0 ||
    !Number.isInteger(frames) ||
    frames < 1 ||
    frames > 3
  )
    throw new TypeError("Invalid native body host sizing");
  const bytes = 8192 + frames * (4096 + 1024 * columns);
  if (!Number.isSafeInteger(bytes)) throw new RangeError("Native body host too large");
  return bytes;
}
function invalid(): never {
  throw new TypeError("Invalid, foreign or retired native body input");
}
function integer(n: number, min = 0): number {
  if (!Number.isSafeInteger(n) || n < min) invalid();
  return n;
}
function viewOf(bytes: Uint8Array) {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}
function sourceReference(vector: Vector, row: number): { flat: FlatVector | null; index: number } {
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  sourceSlot(vector, row, slot);
  return slot;
}
export class NativeBodyHost implements TriggerBodyHost {
  #scope: NativeBodyHostScope | null;
  #record: Uint8Array | null = null;
  #frames: Frame[] = [];
  #jobs: Array<Promise<unknown> | null> = [];
  #producer = false;
  #nextInput = 0;
  #nextRow = 0;
  #closed = false;
  #closing: Promise<void> | null = null;
  readonly #bytes: number;
  readonly #directBodies = new Map<TriggerBody, DirectTriggerBody | null>();
  readonly #bindingDescs = new Map<
    TriggerBody,
    ReadonlyArray<{
      readonly source: "old" | "new";
      readonly position: number;
      readonly columnId: number;
    }>
  >();
  #directBytes = 0;
  readonly #directLimit = 128 * 1024;
  readonly #directCharge: ByteCharge;
  constructor(scope: NativeBodyHostScope) {
    scope.signal.throwIfAborted();
    integer(scope.rootId, 1);
    const columns = scope.statement.catalog.tables.reduce(
      (n, t) => Math.max(n, t.columns.length),
      0,
    );
    this.#bytes = nativeBodyHostBytes(columns, scope.frames);
    if (!scope.charge.allocate(this.#bytes))
      throw new RangeError("Native body host must be admitted");
    this.#scope = scope;
    this.#directCharge = {
      allocate: (bytes: number): boolean => {
        if (!Number.isSafeInteger(bytes) || bytes < 0) return false;
        if (this.#directBytes + bytes > this.#directLimit) return false;
        if (!scope.charge.allocate(bytes)) return false;
        this.#directBytes += bytes;
        return true;
      },
      free: (bytes: number): void => {
        if (bytes <= 0) return;
        this.#directBytes -= bytes;
        scope.charge.free(bytes);
      },
    };
    try {
      this.#record = new Uint8Array(128);
      this.#frames = Array.from({ length: scope.frames }, () => ({
        input: 0,
        command: null,
        program: null,
        view: null,
        phase: "idle",
        tableId: 0,
        schemaVersion: 0,
        from: 0,
        count: 0,
        inlineOnly: false,
        inlineRowId: null,
        inlineImages: null,
        inlineDirect: null,
        terminal: null,
        old: [],
        next: [],
        patches: [],
      }));
      this.#jobs = Array.from({ length: scope.frames }, () => null);
    } catch (error) {
      scope.charge.free(this.#bytes);
      this.#scope = null;
      throw error;
    }
  }
  private get scope() {
    return this.#scope ?? invalid();
  }
  #check(signal?: AbortSignal) {
    if (this.#closed) invalid();
    this.scope.signal.throwIfAborted();
    signal?.throwIfAborted();
  }
  #frame(command: CommandToken, claim = false): Frame {
    this.#check();
    this.scope.commands.budget(command);
    if (command.rootId !== this.scope.rootId) invalid();
    const existing = this.#frames.find((frame) => frame.command === command);
    if (existing) return existing;
    if (!claim) invalid();
    const at = this.#frames.findIndex(
      (frame, index) => frame.phase === "idle" && frame.command === null && !this.#jobs[index],
    );
    const frame = this.#frames[at] ?? invalid();
    frame.command = command;
    return frame;
  }
  #work<T>(command: CommandToken, body: () => Promise<T>, guard = true): Promise<T> {
    let at = this.#frames.findIndex((frame) => frame.command === command);
    if (at < 0)
      at = this.#frames.findIndex((frame, index) => frame.phase === "idle" && !this.#jobs[index]);
    if (at < 0 || this.#jobs[at]) invalid();
    const work = guard ? Promise.resolve(this.scope.statement.guard(body)) : body();
    const pending = work.finally(() => {
      if (this.#jobs[at] === pending) this.#jobs[at] = null;
    });
    this.#jobs[at] = pending;
    return pending;
  }
  #identity(request: Request, frame: Frame) {
    this.#check(request.signal);
    this.scope.commands.budget(request.command);
    if (
      frame.command !== request.command ||
      frame.program?.plan !== request.plan ||
      frame.program.body !== request.body ||
      frame.view !== request.inputView
    )
      invalid();
    if (!nativePlanCatalogCompatible(this.scope.statement, request.plan))
      throw new PlanStaleError(request.plan.catalogVersion, this.scope.statement.catalog.version);
    frame.view.check();
  }
  #rowId(frame: Frame, vector: Vector, row: number): number {
    const p = frame.program ?? invalid(),
      pin = frame.view ?? invalid(),
      root = p.plan.root;
    if (
      root.op !== "modify" ||
      vector.type.kind !== "locator" ||
      vector.type.tableId !== root.tableId
    )
      invalid();
    pin.checkRead();
    const slot = sourceReference(vector, row);
    if (!slot.flat || slot.index < 0 || slot.flat.data.layout !== "f64") invalid();
    const locator = slot.flat.data.values[slot.index];
    if (locator === undefined) invalid();
    integer(locator);
    return integer(pin.internalTable(root.tableId).rowId(locator));
  }
  async #target(frame: Frame, vector: Vector, row: number): Promise<boolean> {
    const root = frame.program?.plan.root ?? invalid(),
      command = frame.command ?? invalid(),
      pin = frame.view ?? invalid();
    if (root.op !== "modify") invalid();
    const rowId = this.#rowId(frame, vector, row);
    const repeated = await this.scope.commands.testAndSetTarget(
      command,
      root.tableId,
      rowId,
      pin,
      this.scope.signal,
    );
    pin.checkRead();
    if (repeated) {
      if (root.onRepeat === "error") throw new RepeatedTargetError(root.tableId, row);
      return false;
    }
    return true;
  }
  async #putRow(
    frame: Frame,
    raw: RowImageRef,
    rowId: number | null,
    images: RowImageRef | null = null,
  ): Promise<void> {
    const p = frame.program ?? invalid(),
      root = p.plan.root,
      command = frame.command ?? invalid(),
      record = this.#record ?? invalid();
    if (root.op !== "modify" || raw.spoolId !== this.scope.rootId) invalid();
    const id = integer(this.#nextRow + 1, 1),
      view = viewOf(record);
    record.fill(0);
    view.setFloat64(0, frame.input, true);
    view.setFloat64(8, command.id, true);
    view.setFloat64(16, frame.count, true);
    view.setFloat64(24, root.tableId, true);
    view.setFloat64(32, rowId ?? -1, true);
    view.setFloat64(40, raw.row, true);
    if (images !== null) view.setFloat64(48, images.row, true);
    await this.scope.directory.put(ROW, id, record);
    this.#check();
    this.#nextRow = id;
    frame.count++;
  }
  async #readRow(
    frame: Frame,
    offset: number,
  ): Promise<{ id: number | null; raw: RowImageRef; images: RowImageRef | null }> {
    const record = this.#record ?? invalid();
    integer(offset);
    if (offset >= frame.count) invalid();
    if (!(await this.scope.directory.get(ROW, frame.from + offset, record))) invalid();
    this.#check();
    const v = viewOf(record),
      root = frame.program?.plan.root ?? invalid();
    if (
      root.op !== "modify" ||
      v.getFloat64(0, true) !== frame.input ||
      v.getFloat64(8, true) !== frame.command?.id ||
      v.getFloat64(16, true) !== offset ||
      v.getFloat64(24, true) !== root.tableId
    )
      invalid();
    const id = v.getFloat64(32, true),
      raw = integer(v.getFloat64(40, true), 1),
      images = v.getFloat64(48, true);
    if (id !== -1) integer(id);
    if (images !== 0) integer(images, 1);
    return {
      id: id === -1 ? null : id,
      raw: { spoolId: this.scope.rootId, row: raw },
      images: images === 0 ? null : { spoolId: this.scope.rootId, row: images },
    };
  }
  async #completeRow(frame: Frame, offset: number, signal: AbortSignal): Promise<void> {
    const p = frame.program ?? invalid(),
      root = p.plan.root;
    if (root.op !== "modify") invalid();
    const table = this.scope.statement.catalog.table(root.tableId) ?? invalid(),
      row = await this.#readRow(frame, offset);
    const link = (columnId: number): RegistryImageLink => ({
      image: row.raw,
      side: "new",
      columnId,
    });
    let images: RowImageRef;
    frame.old.length = frame.next.length = frame.patches.length = 0;
    try {
      if (root.kind === "insert") {
        for (let i = 0; i < table.columns.length; i++) frame.next.push(link(i + 1));
        images = await this.scope.images.compose(table.id, null, frame.next, signal);
      } else {
        if (row.id === null) invalid();
        let old: RowImageRef;
        if (root.oldRow) {
          const start = 1 + (root.kind === "update" ? root.assigned.length : 0);
          for (let i = 0; i < table.columns.length; i++) frame.old.push(link(start + i + 1));
          old = await this.scope.images.compose(table.id, frame.old, null, signal);
        } else old = await this.scope.prefix.capture(table.id, row.id, signal);
        if (root.kind === "delete") images = old;
        else {
          for (const [i, columnId] of root.assigned.entries())
            frame.patches.push({ columnId, value: link(i + 2) });
          images = await this.scope.images.derive(old, "old", frame.patches, signal);
        }
      }
      this.#check(signal);
      frame.view?.checkRead();
      // Refresh the packet: composing/point capture reuses shared directory helpers.
      await this.#readRow(frame, offset);
      const record = this.#record ?? invalid();
      viewOf(record).setFloat64(48, images.row, true);
      await this.scope.directory.put(ROW, frame.from + offset, record);
      this.#check(signal);
      frame.view?.checkRead();
    } finally {
      frame.old.length = frame.next.length = frame.patches.length = 0;
    }
  }
  async #header(frame: Frame, retired = false): Promise<void> {
    const p = frame.program ?? invalid(),
      command = frame.command ?? invalid(),
      record = this.#record ?? invalid(),
      root = p.plan.root;
    if (root.op !== "modify") invalid();
    record.fill(0);
    const v = viewOf(record);
    v.setFloat64(0, this.scope.rootId, true);
    v.setFloat64(8, command.id, true);
    v.setFloat64(16, command.frameId, true);
    v.setFloat64(24, p.schema.id, true);
    v.setFloat64(32, frame.from, true);
    v.setFloat64(40, frame.count, true);
    v.setFloat64(48, p.plan.catalogVersion, true);
    v.setFloat64(56, frame.schemaVersion, true);
    v.setUint8(64, retired ? 2 : 1);
    await this.scope.directory.put(INPUT, frame.input, record);
    this.#check();
  }
  #directFor(body: TriggerBody, plan: PhysicalPlan): DirectTriggerBody | null {
    let cached = this.#directBodies.get(body);
    if (cached === undefined) {
      try {
        cached = DirectTriggerBody.compile(body, plan, this.scope.statement.catalog, {
          charge: this.#directCharge,
          statementTime: this.scope.execution.statementTime,
          sequences: this.scope.execution.sequences ?? null,
          sequenceSession: this.scope.execution.sequenceSession ?? null,
          signal: this.scope.signal,
        });
      } catch {
        cached = null;
      }
      this.#directBodies.set(body, cached);
    }
    return cached;
  }
  #closeDirects(): void {
    for (const direct of this.#directBodies.values()) direct?.close();
    this.#directBodies.clear();
    this.#bindingDescs.clear();
  }
  /** True when any open frame (other than `command`, if provided) holds sealed rows on `tableId`. */
  hasOtherFrameOnTable(command: CommandToken | null, tableId: number): boolean {
    for (const frame of this.#frames) {
      if (frame.phase === "idle" || frame.command === null) continue;
      if (command !== null && frame.command === command) continue;
      if (frame.tableId === tableId) return true;
    }
    return false;
  }
  #bindingDescriptors(
    ownerTableId: number,
    body: TriggerBody,
  ): ReadonlyArray<{
    readonly source: "old" | "new";
    readonly position: number;
    readonly columnId: number;
  }> | null {
    const cached = this.#bindingDescs.get(body);
    if (cached !== undefined) return cached;
    const owner = this.scope.statement.catalog.table(ownerTableId);
    if (owner === undefined) return null;
    const descs: Array<{
      readonly source: "old" | "new";
      readonly position: number;
      readonly columnId: number;
    }> = [];
    for (const b of body.bindings) {
      const position = owner.columns.findIndex((c) => c.id === b.columnId);
      if (position < 0) return null;
      descs.push({ source: b.source, position, columnId: b.columnId });
    }
    this.#bindingDescs.set(body, descs);
    return descs;
  }
  async tryRunDirectBody(request: {
    readonly ownerTableId: number;
    readonly plan: PhysicalPlan;
    readonly body: TriggerBody;
    readonly images: RowImageRef;
    readonly signal: AbortSignal;
  }): Promise<boolean> {
    this.#check(request.signal);
    const scope = this.scope;
    const primary = scope.primary;
    if (primary === undefined || this.#producer) return false;
    if (!planCatalogCompatible(scope.statement, request.plan)) return false;
    const root = request.plan.root;
    if (root.op !== "modify") return false;
    if (root.kind !== "insert" && root.kind !== "update" && root.kind !== "delete") return false;
    const direct = this.#directFor(request.body, request.plan);
    if (direct === null) return false;
    const targetTable = direct.target;
    if (
      !this.#isTerminalBody(targetTable, root.kind, root.assigned) ||
      scope.targets.hasCaptures ||
      this.hasOtherFrameOnTable(null, targetTable.id)
    )
      return false;
    const descs = this.#bindingDescriptors(request.ownerTableId, request.body);
    if (descs === null) return false;
    const bound = await scope.images.readBindingsFast(
      request.images,
      request.ownerTableId,
      descs,
      request.signal,
    );
    if (bound === null) return false;
    let oldRowId: number | null = null;
    let oldCols: readonly Vector[] | null = null;
    let nextCols: readonly Vector[] | null = null;
    let shouldWrite = false;
    let keepDirect = false;
    try {
      if (direct.kind === "insert") {
        const outcome = await direct.evaluateInsert(bound.vectors);
        if (outcome.kind === "fallback" || outcome.terminal !== null || outcome.rows.length > 1) {
          return false;
        }
        const row = outcome.rows[0];
        if (row !== undefined) {
          nextCols = row;
          shouldWrite = true;
          keepDirect = true;
        }
      } else {
        const pin = scope.statement.current();
        const tableView = pin.internalTable(targetTable.id);
        const outcome = await direct.evaluateKeyed(
          bound.vectors,
          tableView,
          (tv, locs, rids, read) => this.#directReadRows(pin, tv, locs, rids, read),
          true,
        );
        if (
          outcome.kind === "fallback" ||
          outcome.terminal !== null ||
          outcome.matches.length > 1
        ) {
          return false;
        }
        const match = outcome.matches[0];
        if (match !== undefined) {
          oldRowId = match.rowId;
          oldCols = match.oldColumns;
          if (root.kind === "update") {
            const colCount = targetTable.columns.length;
            const next = match.oldColumns.slice();
            for (let j = 0; j < root.assigned.length; j++) {
              const colId = root.assigned[j];
              const pos = targetTable.columns.findIndex((c) => c.id === colId);
              const val = match.assignedValues[j];
              if (pos < 0 || pos >= colCount || val === undefined) return false;
              next[pos] = val;
            }
            nextCols = next;
          }
          shouldWrite = true;
          keepDirect = true;
        }
      }
    } finally {
      bound.release();
      if (!keepDirect) direct.retire();
    }
    if (!shouldWrite) return true;
    try {
      const colCount = targetTable.columns.length;
      const widths = new Array<number>(colCount).fill(0);
      if (nextCols !== null) {
        for (let c = 0; c < colCount; c++) {
          const col = targetTable.columns[c];
          if (col !== undefined && layoutOf(col.type) === "varlen") {
            const vec = nextCols[c];
            if (vec === undefined) return false;
            const row = sortRowView(vec, 0);
            if (row.data.layout === "varlen") {
              widths[c] = (row.data.offsets[1] ?? 0) - (row.data.offsets[0] ?? 0);
            }
          }
        }
        for (const index of targetTable.indexes) {
          if (scope.statement.catalog.index(index.id)?.invalid === true) continue;
          if (indexLimitViolation(index, targetTable, nextCols, null, 0, 1) !== null) {
            return false;
          }
        }
      }
      const oldBatch = oldCols === null ? null : { length: 1, selection: null, columns: oldCols };
      const nextBatch =
        nextCols === null ? null : { length: 1, selection: null, columns: nextCols };
      await primary.writeDirect(
        targetTable.id,
        root.kind,
        oldRowId,
        oldBatch,
        nextBatch,
        widths,
        root.kind === "update" ? root.assigned : null,
        scope.commands.allocateDirectId(),
      );
      return true;
    } finally {
      direct.retire();
    }
  }
  async #directReadRows(
    _pin: SnapshotImpl,
    tableView: TableSnapshotImpl,
    _locators: readonly number[],
    rowIds: readonly number[],
    read: ReadonlySet<number> | null,
  ): Promise<readonly Vector[] | null> {
    // Non-waiting read on the table view's own accounted budget (`tableView.budget`). Any memory
    // denial returns null so the caller falls back cleanly to the general NativeInputProgram path.
    try {
      const pending = readRowColumns(tableView, rowIds, read, undefined, true);
      return pending instanceof Promise ? await pending : pending;
    } catch (error) {
      if (error instanceof ReadDeniedError || error instanceof PageBudgetError) {
        return null;
      }
      throw error;
    }
  }
  #isTerminalBody(
    table: DirectTriggerBody["target"],
    kind: "insert" | "update" | "delete",
    assigned: readonly number[],
  ): boolean {
    const catalog = this.scope.statement.catalog;
    if (table.columns.some((c) => c.generatedSql !== null)) return false;
    if (table.foreignKeys.some((fk) => fk.enforced)) return false;
    if (catalog.triggers.some((t) => t.tableId === table.id && t.event === kind)) return false;
    for (const child of catalog.tables) {
      if (child.foreignKeys.some((fk) => fk.parentTableId === table.id)) return false;
    }
    if (kind === "insert") {
      if (table.indexes.some((index) => index.unique && index.invalid !== true)) return false;
    } else if (kind === "update") {
      for (const index of table.indexes) {
        if (
          index.unique &&
          index.invalid !== true &&
          index.columnIds.some((id) => assigned.includes(id))
        )
          return false;
      }
    }
    return true;
  }
  async #spoolDirect(
    request: Request & { parameters: BoundParameters },
    frame: Frame,
    pin: SnapshotImpl,
    direct: DirectTriggerBody,
  ): Promise<boolean> {
    const root = request.plan.root;
    if (root.op !== "modify") invalid();
    const targetTable = direct.target;
    const bindingVectors = request.parameters.slots;
    const isTerminal =
      (root.kind === "insert" || root.kind === "update" || root.kind === "delete") &&
      this.#isTerminalBody(targetTable, root.kind, root.assigned);
    if (direct.kind === "insert") {
      const outcome = await direct.evaluateInsert(bindingVectors);
      if (outcome.kind === "fallback") return false;
      let keepArena = false;
      try {
        this.#identity(request, frame);
        pin.checkRead();
        if (outcome.rows.length <= 1) {
          frame.inlineOnly = true;
          const rowCols = outcome.rows[0];
          if (rowCols !== undefined) {
            let image: RowImageRef;
            if (isTerminal) {
              image = this.scope.images.appendTransient(targetTable.id, null, rowCols);
              frame.inlineDirect = direct;
              keepArena = true;
            } else {
              image = await this.scope.images.append(targetTable.id, null, {
                batch: { length: 1, selection: null, columns: rowCols },
                row: 0,
              });
            }
            this.#identity(request, frame);
            pin.checkRead();
            frame.inlineRowId = null;
            frame.inlineImages = image;
            frame.count = 1;
          }
        } else {
          for (const rowCols of outcome.rows) {
            const image = await this.scope.images.append(targetTable.id, null, {
              batch: { length: 1, selection: null, columns: rowCols },
              row: 0,
            });
            this.#identity(request, frame);
            pin.checkRead();
            await this.#putRow(frame, image, null, image);
            pin.checkRead();
          }
        }
        frame.terminal = outcome.terminal;
      } finally {
        if (!keepArena) direct.retire();
      }
      return true;
    }
    const tableView = pin.internalTable(targetTable.id);
    const outcome = await direct.evaluateKeyed(
      bindingVectors,
      tableView,
      (tv, locs, rids, read) => this.#directReadRows(pin, tv, locs, rids, read),
      true,
    );
    if (outcome.kind === "fallback") return false;
    let keepArena = false;
    try {
      this.#identity(request, frame);
      pin.checkRead();
      const command = frame.command ?? invalid();
      const colCount = targetTable.columns.length;
      const assignedPositions =
        root.kind === "update"
          ? root.assigned.map((id) => targetTable.columns.findIndex((c) => c.id === id))
          : [];
      const singleInline = outcome.matches.length <= 1;
      if (singleInline) frame.inlineOnly = true;
      for (const match of outcome.matches) {
        if (!root.uniqueTargets) {
          const repeated = await this.scope.commands.testAndSetTarget(
            command,
            targetTable.id,
            match.rowId,
            pin,
            this.scope.signal,
          );
          pin.checkRead();
          if (repeated) {
            if (root.onRepeat === "error") throw new RepeatedTargetError(targetTable.id, 0);
            continue;
          }
        }
        let nextCols: Vector[] | null = null;
        if (root.kind === "update") {
          nextCols = match.oldColumns.slice();
          for (let j = 0; j < assignedPositions.length; j++) {
            const pos = assignedPositions[j] ?? -1;
            const val = match.assignedValues[j];
            if (pos < 0 || pos >= colCount || val === undefined) invalid();
            nextCols[pos] = val;
          }
        }
        let image: RowImageRef;
        if (singleInline && isTerminal) {
          image = this.scope.images.appendTransient(targetTable.id, match.oldColumns, nextCols);
          frame.inlineDirect = direct;
          keepArena = true;
        } else {
          const oldBatch = { length: 1, selection: null, columns: match.oldColumns };
          const nextSource =
            nextCols === null
              ? null
              : { batch: { length: 1, selection: null, columns: nextCols }, row: 0 };
          image = await this.scope.images.append(
            targetTable.id,
            { batch: oldBatch, row: 0 },
            nextSource,
          );
        }
        this.#identity(request, frame);
        pin.checkRead();
        if (singleInline) {
          frame.inlineRowId = match.rowId;
          frame.inlineImages = image;
          frame.count = 1;
        } else {
          await this.#putRow(frame, image, match.rowId, image);
        }
        pin.checkRead();
      }
      frame.terminal = outcome.terminal;
    } finally {
      if (!keepArena) direct.retire();
    }
    return true;
  }
  spoolBodyInput(
    request: Parameters<TriggerBodyHost["spoolBodyInput"]>[0],
  ): Promise<TriggerBodyInput> {
    return this.#spool(request);
  }
  spoolRootInput(
    request: Omit<Parameters<TriggerBodyHost["spoolBodyInput"]>[0], "body">,
  ): Promise<TriggerBodyInput> {
    return this.#spool({ ...request, body: null });
  }
  #spool(request: Request & { parameters: BoundParameters }): Promise<TriggerBodyInput> {
    const frame = this.#frame(request.command, true);
    if (frame.phase !== "idle" || this.#producer) invalid();
    const program = this.scope.programs.get(request.plan, request.body),
      pin = this.scope.statement.writerView(request.inputView);
    pin.checkRead();
    frame.input = integer(this.#nextInput + 1, 1);
    this.#nextInput = frame.input;
    frame.command = request.command;
    frame.program = program;
    frame.view = pin;
    frame.from = this.#nextRow + 1;
    frame.count = 0;
    frame.phase = "source";
    const table =
      this.scope.statement.catalog.table(
        request.plan.root.op === "modify" ? request.plan.root.tableId : invalid(),
      ) ?? invalid();
    frame.tableId = table.id;
    frame.schemaVersion = table.schemaVersion;
    return this.#work(request.command, async () => {
      this.#producer = true;
      let query: PrepaidQueryGovernor | null = null;
      try {
        this.#identity(request, frame);
        const root = request.plan.root;
        if (root.op !== "modify") invalid();
        // Fast path for simple trigger bodies: evaluates directly without compiling/opening
        // QueryRuntime, PrepaidQueryGovernor, TableScan or NativePrefixImages.
        if (request.body !== null) {
          const direct = this.#directFor(request.body, request.plan);
          if (direct !== null && (await this.#spoolDirect(request, frame, pin, direct))) {
            pin.checkRead();
            if (!frame.inlineOnly) {
              await this.#header(frame);
              pin.checkRead();
            }
            frame.phase = "sealed";
            return { rootId: this.scope.rootId, id: frame.input };
          }
          // Falling back to NativeInputProgram: free direct scratch so prelude has full room.
          frame.inlineOnly = false;
          frame.inlineRowId = null;
          frame.inlineImages = null;
          this.#closeDirects();
        }
        query = new PrepaidQueryGovernor(this.scope.query);
        const preTargets =
          root.kind === "update" && root.onRepeat === "error" && !root.uniqueTargets;
        const spoolState = { allCompleted: true };
        frame.terminal = await program.input.run(
          {
            inputView: pin,
            parameters: request.parameters,
            signal: request.signal,
            metadata: this.scope.charge,
            execution: { ...this.scope.execution, governor: query },
            allowInvalidatedCatalog: true,
            ...(preTargets
              ? {
                  targets: {
                    charge: this.scope.charge,
                    visit: (v: Vector, row: number) => this.#target(frame, v, row),
                  },
                }
              : {}),
          },
          (capture) => {
            let pending: Promise<void> | null = null;
            const targetTable = this.scope.statement.catalog.table(root.tableId);
            const assignedPositions =
              root.kind === "update" && targetTable !== undefined
                ? root.assigned.map((id) => targetTable.columns.findIndex((c) => c.id === id))
                : null;
            return {
              push: (batch, transfer) => {
                pending = (async () => {
                  try {
                    const count = batch.selection?.count ?? batch.length;
                    // Fast single-pass image append for INSERT (columns already in catalog order)
                    // and UPDATE/DELETE when OLD rows fit in the bounded direct reader (avoids
                    // writing raw images, NativePrefixImages.capture, and RegistryImages.derive).
                    if (
                      root.kind === "insert" &&
                      targetTable?.columns.length === batch.columns.length
                    ) {
                      for (let k = 0; k < count; k++) {
                        this.#identity(request, frame);
                        pin.checkRead();
                        const row = batch.selection?.rows[k] ?? k;
                        const image = await this.scope.images.append(
                          targetTable.id,
                          null,
                          { batch, row },
                          capture,
                        );
                        this.#identity(request, frame);
                        pin.checkRead();
                        await this.#putRow(frame, image, null, image);
                        pin.checkRead();
                      }
                      return;
                    }
                    if (
                      (root.kind === "update" || root.kind === "delete") &&
                      targetTable !== undefined &&
                      !root.oldRow &&
                      count > 0
                    ) {
                      const survivingRows: number[] = [];
                      const survivingRowIds: number[] = [];
                      for (let k = 0; k < count; k++) {
                        this.#identity(request, frame);
                        pin.checkRead();
                        const row = batch.selection?.rows[k] ?? k;
                        const locator = batch.columns[0];
                        if (!locator) invalid();
                        if (
                          !preTargets &&
                          !root.uniqueTargets &&
                          !(await this.#target(frame, locator, row))
                        )
                          continue;
                        survivingRows.push(row);
                        survivingRowIds.push(this.#rowId(frame, locator, row));
                      }
                      if (survivingRows.length === 0) return;
                      const SLICE = 128;
                      for (let start = 0; start < survivingRows.length; start += SLICE) {
                        const end = Math.min(survivingRows.length, start + SLICE);
                        const sliceRowIds = survivingRowIds.slice(start, end);
                        const oldCols = await this.#directReadRows(
                          pin,
                          pin.internalTable(targetTable.id),
                          [],
                          sliceRowIds,
                          null,
                        );
                        if (oldCols !== null && oldCols.length === targetTable.columns.length) {
                          const sliceLen = end - start;
                          const oldBatch = { length: sliceLen, selection: null, columns: oldCols };
                          for (let i = 0; i < sliceLen; i++) {
                            this.#identity(request, frame);
                            pin.checkRead();
                            const row = survivingRows[start + i] ?? 0;
                            const rowId = sliceRowIds[i] ?? 0;
                            let oldSource = { batch: oldBatch, row: i };
                            let nextSource: {
                              readonly batch: {
                                readonly length: number;
                                readonly selection: null;
                                readonly columns: readonly Vector[];
                              };
                              readonly row: number;
                            } | null = null;
                            if (root.kind === "update" && assignedPositions !== null) {
                              if (row === i && batch.length >= sliceLen) {
                                const nextCols = oldCols.slice();
                                for (let j = 0; j < assignedPositions.length; j++) {
                                  const pos = assignedPositions[j] ?? -1;
                                  const assignedVec = batch.columns[j + 1];
                                  if (pos < 0 || assignedVec === undefined) invalid();
                                  nextCols[pos] = assignedVec;
                                }
                                nextSource = {
                                  batch: { length: sliceLen, selection: null, columns: nextCols },
                                  row: i,
                                };
                              } else {
                                const oneOld = oldCols.map((ov) => sortRowView(ov, i));
                                const oneNext = oneOld.slice();
                                for (let j = 0; j < assignedPositions.length; j++) {
                                  const pos = assignedPositions[j] ?? -1;
                                  const assignedVec = batch.columns[j + 1];
                                  if (pos < 0 || assignedVec === undefined) invalid();
                                  oneNext[pos] = sortRowView(assignedVec, row);
                                }
                                oldSource = {
                                  batch: { length: 1, selection: null, columns: oneOld },
                                  row: 0,
                                };
                                nextSource = {
                                  batch: { length: 1, selection: null, columns: oneNext },
                                  row: 0,
                                };
                              }
                            }
                            const image = await this.scope.images.append(
                              targetTable.id,
                              oldSource,
                              nextSource,
                              capture,
                            );
                            this.#identity(request, frame);
                            pin.checkRead();
                            await this.#putRow(frame, image, rowId, image);
                            pin.checkRead();
                          }
                          continue;
                        }
                        // Bounded direct read denied: fall back to raw images + #completeRow.
                        spoolState.allCompleted = false;
                        for (let i = start; i < end; i++) {
                          this.#identity(request, frame);
                          pin.checkRead();
                          const row = survivingRows[i] ?? 0;
                          const rowId = survivingRowIds[i] ?? 0;
                          const image = await this.scope.images.append(
                            program.schema.id,
                            null,
                            { batch, row },
                            capture,
                          );
                          this.#identity(request, frame);
                          pin.checkRead();
                          await this.#putRow(frame, image, rowId);
                          pin.checkRead();
                        }
                      }
                      return;
                    }
                    spoolState.allCompleted = false;
                    for (let k = 0; k < count; k++) {
                      this.#identity(request, frame);
                      pin.checkRead();
                      const row = batch.selection?.rows[k] ?? k,
                        locator = batch.columns[0];
                      let rowId: number | null = null;
                      if (root.kind !== "insert") {
                        if (!locator) invalid();
                        if (
                          !preTargets &&
                          !root.uniqueTargets &&
                          !(await this.#target(frame, locator, row))
                        )
                          continue;
                        rowId = this.#rowId(frame, locator, row);
                      }
                      const image = await this.scope.images.append(
                        program.schema.id,
                        null,
                        { batch, row },
                        capture,
                      );
                      this.#identity(request, frame);
                      pin.checkRead();
                      await this.#putRow(frame, image, rowId);
                      pin.checkRead();
                    }
                  } finally {
                    transfer?.release();
                  }
                })();
                return "blocked";
              },
              ready: () => pending ?? Promise.resolve(),
              finish: () => undefined,
              abort: () => undefined,
            };
          },
        );
        await query.close();
        query = null;
        this.scope.releaseIdleStep();
        this.#identity(request, frame);
        // Every row was computed before the first BEFORE trigger runs. One row is in PostgreSQL's
        // order anyway; more are not when both sides take values from one sequence.
        if (
          frame.count > 1 &&
          (root.kind === "insert" || root.kind === "update" || root.kind === "delete") &&
          rowsMeetSequences(request.plan, [root.kind], this.scope.statement.catalog, (body) =>
            this.scope.programs.planOf(body),
          )
        )
          throw new UnsupportedPlanError(SHARED_SEQUENCE);
        pin.checkRead();
        if (!spoolState.allCompleted) {
          for (let offset = 0; offset < frame.count; offset++) {
            await this.scope.checkpoint();
            this.#identity(request, frame);
            pin.checkRead();
            const existing = await this.#readRow(frame, offset);
            if (existing.images === null) await this.#completeRow(frame, offset, request.signal);
          }
          this.scope.releaseIdleStep();
        }
        pin.checkRead();
        await this.#header(frame);
        pin.checkRead();
        frame.phase = "sealed";
        return { rootId: this.scope.rootId, id: frame.input };
      } finally {
        await query?.close();
        this.#producer = false;
      }
    });
  }
  applyBodyInput(request: Parameters<TriggerBodyHost["applyBodyInput"]>[0]): Promise<void> {
    return this.#apply(request);
  }
  async applyRootInput(
    request: Omit<Parameters<TriggerBodyHost["applyBodyInput"]>[0], "body">,
  ): Promise<number> {
    await this.#apply({ ...request, body: null });
    return this.#frame(request.command).count;
  }
  #apply(request: Request & { input: TriggerBodyInput; hooks: NativeRowHooks }): Promise<void> {
    const frame = this.#frame(request.command);
    this.#identity(request, frame);
    if (
      frame.phase !== "sealed" ||
      request.input.rootId !== this.scope.rootId ||
      request.input.id !== frame.input
    )
      invalid();
    frame.phase = "apply";
    return this.#work(request.command, async () => {
      const root = request.plan.root;
      if (root.op !== "modify" || !(["insert", "update", "delete"] as string[]).includes(root.kind))
        invalid();
      for (let offset = 0; offset < frame.count; offset++) {
        const cp = this.scope.checkpoint();
        if (cp instanceof Promise) await cp;
        this.#identity(request, frame);
        const row =
          frame.inlineOnly && offset === 0
            ? { id: frame.inlineRowId, images: frame.inlineImages }
            : await this.#readRow(frame, offset);
        if (!row.images) invalid();
        if (row.id !== null) {
          const current = await this.scope.targets.resolve(root.tableId, row.id);
          if (current?.rowId !== row.id)
            throw new Error("A trigger changed a sealed modification target");
        }
        this.scope.releaseIdleStep();
        if (!frame.inlineOnly) this.scope.images.enableRowCache(row.images.row);
        try {
          await this.scope.rows.write(
            request.command,
            root.tableId,
            root.kind as "insert" | "update" | "delete",
            row.images,
            row.id,
            request.hooks,
            request.signal,
            root.kind === "update" ? root.assigned : null,
          );
        } finally {
          if (!frame.inlineOnly) this.scope.images.clearRowCache();
        }
      }
      this.#identity(request, frame);
      if (frame.terminal) throw frame.terminal;
      frame.phase = "applied";
    });
  }
  releaseBodyInput(command: CommandToken, input: TriggerBodyInput): Promise<void> {
    this.#check();
    if (command.rootId !== this.scope.rootId || input.rootId !== this.scope.rootId) invalid();
    const inlineFrame = this.#frames.find(
      (frame) => frame.inlineOnly && frame.command === command && frame.input === input.id,
    );
    if (inlineFrame !== undefined) {
      this.#reset(inlineFrame);
      return Promise.resolve();
    }
    return this.#work(
      command,
      async () => {
        const record = this.#record ?? invalid();
        if (!(await this.scope.directory.get(INPUT, input.id, record))) invalid();
        this.#check();
        const view = viewOf(record);
        if (
          view.getFloat64(0, true) !== input.rootId ||
          view.getFloat64(8, true) !== command.id ||
          view.getFloat64(16, true) !== command.frameId
        )
          invalid();
        if (view.getUint8(64) === 2) return;
        const frame =
          this.#frames.find((frame) => frame.command === command && frame.input === input.id) ??
          invalid();
        if (frame.input !== input.id || frame.command !== command) invalid();
        await this.#header(frame, true);
        this.#reset(frame);
      },
      false,
    );
  }
  #reset(frame: Frame) {
    frame.input = 0;
    frame.tableId = 0;
    frame.schemaVersion = 0;
    frame.command = null;
    frame.program = null;
    frame.view = null;
    frame.phase = "idle";
    if (frame.inlineDirect !== null) {
      this.#scope?.images.clearTransient(frame.inlineImages);
      frame.inlineDirect.retire();
      frame.inlineDirect = null;
    }
    frame.count = frame.from = 0;
    frame.inlineOnly = false;
    frame.inlineRowId = null;
    frame.inlineImages = null;
    frame.terminal = null;
    frame.old.length = frame.next.length = frame.patches.length = 0;
  }
  close(): Promise<void> {
    return (this.#closing ??= (async () => {
      this.#closed = true;
      const scope = this.#scope;
      if (!scope) return;
      scope.abortRoot(new Error("Native body host closed"));
      await Promise.all(
        this.#jobs
          .filter((job): job is Promise<unknown> => job !== null)
          .map((job) => job.catch(() => undefined)),
      );
      this.#closeDirects();
      for (const frame of this.#frames) this.#reset(frame);
      this.#frames = [];
      this.#jobs = [];
      this.#record = null;
      this.#scope = null;
      scope.charge.free(this.#bytes);
    })());
  }
}
