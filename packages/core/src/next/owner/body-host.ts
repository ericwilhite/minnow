/** Concrete non-ending trigger/body host. Whole raw input and complete OLD rows seal before
 * mutations. Directory packets contain scalar identities; only three frames are resident. */
import type { Snapshot } from "../access/snapshot.js";
import { RepeatedTargetError, type CardinalityViolationError } from "../access/modify.js";
import type { CommandToken, NativeRowHooks, RowImageRef } from "../access/statement-command.js";
import type { PhysicalPlan } from "../ir/ir.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import type { BoundParameters, ExecuteRequest } from "../exec/executor.js";
import { PlanStaleError, UnsupportedPlanError, type ExecutionError } from "../exec/errors.js";
import type { TriggerBodyHost, TriggerBodyInput } from "../exec/trigger-body.js";
import type { TriggerBody } from "../access/trigger-def.js";
import { sourceSlot } from "../write/columns.js";
import type { StatementImpl } from "../write/transaction.js";
import type { SnapshotImpl } from "../write/view.js";
import type { RegistryDirectory } from "./registry-directory.js";
import type { RegistryImages, RegistryImageLink, RegistryImagePatch } from "./registry-images.js";
import type { RegistryCommands } from "./registry-commands.js";
import type { NativePrefixImages } from "./prefix-images.js";
import type { NativeRows } from "./native-rows.js";
import type { RegistryTargets } from "./registry-targets.js";
import { PrepaidQueryGovernor, type PrepaidQueryScope } from "./prepaid-query.js";
import { nativePlanCatalogCompatible } from "./native-input.js";
import { rowsMeetSequences, SHARED_SEQUENCE } from "./sequence-order.js";
import { clauseAt, mergeClauses, type MergeClause } from "./native-merge.js";
import type { NativeCommandChecks } from "./command-checks.js";
import type { NativeBodyPrograms, NativeBodyProgram } from "./body-programs.js";
const INPUT = 12,
  ROW = 13,
  /** By a row's ID, its offset in the input. */
  OFFSET = 21;
/** In a ROW record: whether it is written, and the row that waits for it to be. */
const WRITTEN_AT = 64,
  WAITING_AT = 72;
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
  schemaVersion: number;
  from: number;
  count: number;
  /** The command has recorded a row this input changes: it would refuse the same row again. */
  targeted: boolean;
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
  readonly checks: Pick<NativeCommandChecks, "parentKeyHolder">;
  /** The keys of a table that a row must leave before another one takes them (registry-following.ts). */
  passedKeys(tableId: number, deletes: boolean): readonly number[];
  readonly charge: ByteCharge;
  readonly query: PrepaidQueryScope;
  readonly execution: Omit<
    ExecuteRequest,
    "snapshot" | "parameters" | "statement" | "signal" | "governor"
  >;
  readonly signal: AbortSignal;
  abortRoot(reason: unknown): void;
  checkpoint(): Promise<void>;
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
/** What the rows of a program write. Only MERGE has several clauses. */
function clausesOf(program: NativeBodyProgram | null): readonly MergeClause[] {
  const { plan } = program ?? invalid(),
    { root } = plan;
  if (root.op !== "modify") invalid();
  const { kind } = root;
  if (kind === "insert") return [{ kind, columnIds: [], start: 0 }];
  if (kind === "update" || kind === "delete") return [{ kind, columnIds: root.assigned, start: 1 }];
  return mergeClauses(plan) ?? invalid();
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
    try {
      this.#record = new Uint8Array(128);
      this.#frames = Array.from({ length: scope.frames }, () => ({
        input: 0,
        command: null,
        program: null,
        view: null,
        phase: "idle",
        schemaVersion: 0,
        from: 0,
        count: 0,
        targeted: false,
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
    frame.targeted = true;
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
    clause: number,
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
    view.setFloat64(56, clause, true);
    await this.scope.directory.put(ROW, id, record);
    this.#check();
    this.#nextRow = id;
    frame.count++;
  }
  async #readRow(
    frame: Frame,
    offset: number,
  ): Promise<{
    id: number | null;
    raw: RowImageRef;
    images: RowImageRef | null;
    write: MergeClause;
  }> {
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
      write: clausesOf(frame.program)[v.getFloat64(56, true)] ?? invalid(),
    };
  }
  async #completeRow(frame: Frame, offset: number, signal: AbortSignal): Promise<void> {
    const p = frame.program ?? invalid(),
      root = p.plan.root;
    if (root.op !== "modify") invalid();
    const table = this.scope.statement.catalog.table(root.tableId) ?? invalid(),
      row = await this.#readRow(frame, offset),
      { kind, columnIds, start } = row.write;
    const link = (columnId: number): RegistryImageLink => ({
      image: row.raw,
      side: "new",
      columnId,
    });
    let images: RowImageRef;
    frame.old.length = frame.next.length = frame.patches.length = 0;
    try {
      if (kind === "insert") {
        for (let i = 0; i < table.columns.length; i++) frame.next.push(link(start + i + 1));
        images = await this.scope.images.compose(table.id, null, frame.next, signal);
      } else {
        if (row.id === null) invalid();
        let old: RowImageRef;
        if (root.oldRow) {
          const first = start + columnIds.length;
          for (let i = 0; i < table.columns.length; i++) frame.old.push(link(first + i + 1));
          old = await this.scope.images.compose(table.id, frame.old, null, signal);
        } else old = await this.scope.prefix.capture(table.id, row.id, signal);
        if (kind === "delete") images = old;
        else {
          for (const [i, columnId] of columnIds.entries())
            frame.patches.push({ columnId, value: link(start + i + 1) });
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
  /**
   * Runs the query of `request` and spools its rows, none of which is applied yet. So a query that
   * was refused memory can run again, once all it held is given back and what it needed is waited
   * for (`#spool`).
   */
  async #produce(
    request: Request & { parameters: BoundParameters },
    frame: Frame,
    program: NativeBodyProgram,
    pin: SnapshotImpl,
    query: PrepaidQueryGovernor,
  ): Promise<Frame["terminal"]> {
    const root = request.plan.root;
    if (root.op !== "modify") invalid();
    const clauses = clausesOf(program);
    const preTargets = root.kind === "update" && root.onRepeat === "error" && !root.uniqueTargets;
    return program.input.run(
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
          : {
              rows: () =>
                this.scope.programs.rows(program, request.parameters.slots, pin, {
                  ...this.scope.execution,
                  signal: request.signal,
                }),
            }),
      },
      (capture) => {
        let pending: Promise<void> | null = null;
        return {
          push: (batch, transfer) => {
            pending = (async () => {
              try {
                for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
                  this.#identity(request, frame);
                  pin.checkRead();
                  const row = batch.selection?.rows[k] ?? k,
                    locator = batch.columns[0],
                    clause = root.kind === "merge" ? clauseAt(batch.columns, row) : 0;
                  if (clause === null) continue;
                  const { kind } = clauses[clause] ?? invalid();
                  if (kind === "nothing") continue;
                  let rowId: number | null = null;
                  if (kind !== "insert") {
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
                  await this.#putRow(frame, image, rowId, clause);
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
    frame.targeted = false;
    frame.phase = "source";
    const table =
      this.scope.statement.catalog.table(
        request.plan.root.op === "modify" ? request.plan.root.tableId : invalid(),
      ) ?? invalid();
    frame.schemaVersion = table.schemaVersion;
    return this.#work(request.command, async () => {
      this.#producer = true;
      let query: PrepaidQueryGovernor | null = null;
      try {
        this.#identity(request, frame);
        const root = request.plan.root;
        if (root.op !== "modify") invalid();
        const clauses = clausesOf(program);
        for (let floor = 0; ;) {
          query = new PrepaidQueryGovernor(this.scope.query, floor);
          try {
            frame.terminal = await this.#produce(request, frame, program, pin, query);
            break;
          } catch (error) {
            const needed = query.refusedBytes;
            await query.close();
            query = null;
            // A second run would call a volatile function again, or meet its own targets.
            if (
              !(error instanceof MemoryAdmissionError) ||
              needed <= floor ||
              request.plan.volatile ||
              frame.targeted
            )
              throw error;
            // Twice as much each time, as far as a query may size itself, so that a value which
            // grows step by step is not computed again for each of its steps.
            floor = Math.max(needed, Math.min(2 * floor, this.scope.query.sizingBytes?.() ?? 0));
            // The rows of the refused run stay in the spool; nothing reads them.
            frame.from = this.#nextRow + 1;
            frame.count = 0;
          }
        }
        await query.close();
        query = null;
        this.scope.releaseIdleStep();
        this.#identity(request, frame);
        // Every row was computed before the first BEFORE trigger runs. One row is in PostgreSQL's
        // order anyway; more are not when both sides take values from one sequence.
        if (
          frame.count > 1 &&
          rowsMeetSequences(
            request.plan,
            clauses.flatMap(({ kind }) => (kind === "nothing" ? [] : [kind])),
            this.scope.statement.catalog,
            (body) => this.scope.programs.planOf(body),
          )
        )
          throw new UnsupportedPlanError(SHARED_SEQUENCE);
        pin.checkRead();
        for (let offset = 0; offset < frame.count; offset++) {
          await this.scope.checkpoint();
          this.#identity(request, frame);
          pin.checkRead();
          await this.#completeRow(frame, offset, request.signal);
        }
        this.scope.releaseIdleStep();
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
  /** The keys that one row of the input may take from another. */
  async #passedKeys(frame: Frame, tableId: number): Promise<readonly number[]> {
    const kinds = new Set(clausesOf(frame.program).map(({ kind }) => kind)),
      leaves = kinds.has("update") || kinds.has("delete"),
      deletes = kinds.has("delete") && (kinds.has("update") || kinds.has("insert"));
    const keys = leaves && frame.count > 1 ? this.scope.passedKeys(tableId, deletes) : [];
    if (keys.length === 0) return keys;
    const record = this.#record ?? invalid();
    for (let offset = 0; offset < frame.count; offset++) {
      const { id } = await this.#readRow(frame, offset);
      if (id === null) continue;
      record.fill(0);
      viewOf(record).setFloat64(0, offset, true);
      await this.scope.directory.put(OFFSET, id, record, frame.input);
      this.#check();
    }
    return keys;
  }
  /**
   * Writes the row at `offset`, and before it each one that still has a key this one takes. In a
   * circle there is no such order: its first row is then written early, and refused with its actions.
   */
  async #leaversFirst(
    frame: Frame,
    keys: readonly number[],
    offset: number,
    write: (offset: number) => Promise<void>,
    signal: AbortSignal,
  ): Promise<void> {
    const { directory } = this.scope,
      record = this.#record ?? invalid(),
      view = viewOf(record);
    const mark = async (at: number, change: () => void): Promise<void> => {
      if (!(await directory.get(ROW, frame.from + at, record))) invalid();
      change();
      await directory.put(ROW, frame.from + at, record);
      this.#check(signal);
    };
    for (let at = offset; ;) {
      await this.#readRow(frame, at);
      if (view.getUint8(WRITTEN_AT) === 0) {
        const leaver = await this.#leaverOf(frame, keys, at, signal);
        if (leaver !== null && leaver !== offset) {
          const waiting = at;
          await mark(leaver, () => {
            view.setFloat64(WAITING_AT, waiting + 1, true);
          });
          at = leaver;
          continue;
        }
        await write(at);
        await mark(at, () => {
          view.setUint8(WRITTEN_AT, 1);
        });
      }
      if (at === offset) return;
      await this.#readRow(frame, at);
      at = view.getFloat64(WAITING_AT, true) - 1;
    }
  }
  /** The offset of a row still to be written that has a key the one at `offset` takes. */
  async #leaverOf(
    frame: Frame,
    keys: readonly number[],
    offset: number,
    signal: AbortSignal,
  ): Promise<number | null> {
    const { directory, checks } = this.scope,
      record = this.#record ?? invalid(),
      view = viewOf(record),
      { id, images, write } = await this.#readRow(frame, offset),
      { root } = frame.program?.plan ?? invalid();
    if (images === null || root.op !== "modify") invalid();
    if (write.kind === "delete") return null;
    for (const key of keys) {
      const holder = await checks.parentKeyHolder(
        { tableId: root.tableId, images },
        key,
        signal,
        "new",
      );
      this.#check(signal);
      if (holder === null || holder === id) continue;
      if (!(await directory.get(OFFSET, holder, record, frame.input))) continue;
      const at = view.getFloat64(0, true);
      await this.#readRow(frame, at);
      if (view.getUint8(WRITTEN_AT) === 0 && view.getFloat64(WAITING_AT, true) === 0) return at;
    }
    return null;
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
      if (root.op !== "modify") invalid();
      const passed = await this.#passedKeys(frame, root.tableId);
      const write = async (offset: number): Promise<void> => {
        await this.scope.checkpoint();
        this.#identity(request, frame);
        const row = await this.#readRow(frame, offset);
        const { kind } = row.write;
        if (!row.images || kind === "nothing") invalid();
        if (row.id !== null) {
          const current = await this.scope.targets.resolve(root.tableId, row.id);
          if (current?.rowId !== row.id)
            throw new Error("A trigger changed a sealed modification target");
        }
        this.scope.releaseIdleStep();
        await this.scope.rows.write(
          request.command,
          root.tableId,
          kind,
          row.images,
          row.id,
          request.hooks,
          request.signal,
          request.body !== null ? "body" : this.scope.statement.takesKeys ? "row" : "statement",
        );
      };
      for (let offset = 0; offset < frame.count; offset++)
        if (passed.length === 0) await write(offset);
        else await this.#leaversFirst(frame, passed, offset, write, request.signal);
      this.#identity(request, frame);
      if (frame.terminal) throw frame.terminal;
      frame.phase = "applied";
    });
  }
  releaseBodyInput(command: CommandToken, input: TriggerBodyInput): Promise<void> {
    this.#check();
    if (command.rootId !== this.scope.rootId || input.rootId !== this.scope.rootId) invalid();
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
    frame.schemaVersion = 0;
    frame.command = null;
    frame.program = null;
    frame.view = null;
    frame.phase = "idle";
    frame.count = frame.from = 0;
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
      for (const frame of this.#frames) this.#reset(frame);
      this.#frames = [];
      this.#jobs = [];
      this.#record = null;
      this.#scope = null;
      scope.charge.free(this.#bytes);
    })());
  }
}
