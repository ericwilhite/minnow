/** Original follow inputs bind by scalar RI ID. Queued entries never change, and every
 * range shares the root directory. Source capture is a checkpoint, not an AFTER drain. */
import { ownedController, withLinkedSignal } from "../signals.js";
import {
  updateAction,
  updateActionOf,
  type CatalogView,
  type ForeignKeyDef,
  type IndexDef,
  type TableDef,
} from "../access/catalog.js";
import type {
  CommandToken,
  ReferentialEntry,
  RowTargetRange,
} from "../access/statement-command.js";
import type { MaybePromise } from "../access/key-index.js";
import type { ByteCharge } from "../vector/varlen.js";
import { SpillCorruptionError } from "../spill/contract.js";
import { crossedKeys, crossedKeysRefusal, doKeysShare } from "../write/crossed-keys.js";
import { earlyKeyRefusal, reusedKeyRefusal } from "../write/referential-order.js";
import type { AcceptedCommandRow, RegistryCommands } from "./registry-commands.js";
import type { RegistryDirectory } from "./registry-directory.js";
import type { RegistryTargets } from "./registry-targets.js";
import type { NativeChildInputRef } from "./child-inputs.js";
import type { NativeCommandChecks } from "./command-checks.js";

const REGISTRY_FOLLOWING_BYTES = 1024;
export function registryFollowingBytes(catalog: CatalogView, frames = 3): number {
  if (!Number.isInteger(frames) || frames < 1 || frames > 3) invalid();
  let keys = 0;
  for (const table of catalog.tables)
    for (const fk of table.foreignKeys) if (updateAction(fk) === "follow") keys++;
  const bytes = REGISTRY_FOLLOWING_BYTES + 256 + 8 * keys + frames * (256 + 8 * keys);
  if (!Number.isSafeInteger(bytes)) invalid();
  return bytes;
}
const FOLLOWING = 9,
  FOLLOW_INPUT = 14,
  FOLLOW_TARGET_NAMESPACE = 15,
  FOLLOW_TARGET_BITMAP = 16,
  LATE_CHILD = 19,
  LATE_KEY = 20;
type ParentRow = Pick<AcceptedCommandRow, "tableId" | "images">;
interface Crossing {
  /** The other foreign key. */
  readonly id: number;
  /**
   * A unique key of the parent that it takes shared columns from, and the columns that the first one
   * takes them from: if these have the same values in a row, no other row has them.
   */
  readonly key: { readonly indexId: number; readonly same: readonly number[] } | null;
}
export interface RegistryFollowingScope {
  readonly rootId: number;
  readonly frames?: number;
  readonly catalog: CatalogView;
  /** Whether the statement, with its triggers and foreign-key actions, may write the table. */
  readonly writes?: (tableId: number) => boolean;
  /** Whether a trigger body can meet a reference that moves (moving-references.ts). */
  readonly meetsMoves?: () => boolean;
  readonly commands: Pick<
    RegistryCommands,
    "verify" | "rowReferentialEntries" | "resolveReferential" | "active"
  >;
  readonly directory: RegistryDirectory;
  readonly targets: RegistryTargets;
  readonly checks: Pick<
    NativeCommandChecks,
    | "captureChildren"
    | "hadInBoth"
    | "missingParentRefusal"
    | "parentKeyChanged"
    | "parentKeyHolder"
    | "sameParentKeyLeft"
    | "takenKeyRefusal"
  >;
  readonly charge: ByteCharge;
  readonly signal: AbortSignal;
}
function invalid(): never {
  throw new TypeError("Invalid, unprepared or retired native follow input");
}
function corrupt(): never {
  throw new SpillCorruptionError("Invalid native follow binding");
}
const asks = (action: ForeignKeyDef["onUpdate"]): boolean =>
  action === "restrict" || action === "noAction";
const viewOf = (bytes: Uint8Array) =>
  new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
/** The rows of one UPDATE whose keys changed, for `crossedKeys`: before its first action. */
class CrossedRows {
  readonly #scope: Pick<RegistryFollowingScope, "catalog" | "checks">;
  readonly #changed = new Set<number>();
  /** The keys that a row left and another one has now. */
  readonly #taken = new Set<number>();
  #table: TableDef | null = null;
  /** The row being added, and how many there were. */
  #row = 0;
  #rows = 0;
  readonly #seen = new Set<number>();
  constructor(scope: Pick<RegistryFollowingScope, "catalog" | "checks">) {
    this.#scope = scope;
  }
  /** `row` left its key `indexId`. */
  async add(row: AcceptedCommandRow, indexId: number, signal: AbortSignal): Promise<void> {
    const { catalog, checks } = this.#scope;
    this.#table ??= catalog.table(row.tableId) ?? invalid();
    if (this.#row !== row.images.row) {
      this.#row = row.images.row;
      this.#rows++;
      this.#seen.clear();
    }
    // (Several foreign keys may reference it.)
    if (this.#seen.has(indexId)) return;
    this.#seen.add(indexId);
    const { unique, columnIds } = this.#table.indexes.find(({ id }) => id === indexId) ?? invalid();
    for (const id of columnIds)
      if (
        !this.#changed.has(id) &&
        (columnIds.length === 1 || (await checks.parentKeyChanged(row, indexId, signal, id)))
      )
        this.#changed.add(id);
    if (
      unique &&
      !this.#taken.has(indexId) &&
      (await checks.parentKeyHolder(row, indexId, signal)) !== null
    )
      this.#taken.add(indexId);
  }
  /** Refuses the statement if its actions may write one column over two paths. */
  check(): void {
    // (A single row has one order.)
    if (this.#table === null || this.#rows < 2) return;
    for (const keys of crossedKeys(this.#scope.catalog, this.#table, this.#changed)) {
      const isTaken = keys.row !== null && this.#taken.has(keys.row);
      if (keys.row === null || isTaken) throw crossedKeysRefusal(this.#table, keys, isTaken);
    }
  }
}
export class RegistryFollowing {
  readonly #stop = ownedController();
  #scope: RegistryFollowingScope | null;
  #record: Uint8Array | null = null;
  #pending: Promise<unknown> | null = null;
  #closing: Promise<void> | null = null;
  #failure: { reason: unknown } | null = null;
  #closed = false;
  #nextVisited = 0;
  /** Whether `#reserve` recorded any key. */
  #leftLateOnce = false;
  /** Tables with rows the statement wrote: only these may hold a key that a deleted row left. */
  readonly #written = new Set<number>();
  /** The foreign keys whose parent key the statement changed, whatever their action. */
  readonly #changed = new Set<number>();
  /** For a foreign key, the refusal if its parent key changes too (`#meets`). */
  readonly #unordered = new Map<number, Error>();
  /** For a foreign key, `#crossed`. */
  readonly #crossings = new Map<number, readonly Crossing[]>();
  /** Per child table, the actions still to run that move children off a key left late. */
  readonly #toMove = new Map<number, number>();
  readonly #apart = new Map<number, boolean>();
  readonly #bytes: number;
  #keys: Float64Array | null = null;
  #groups: Array<{ command: CommandToken | null; heads: Float64Array }> = [];
  #meetsMoves: boolean | null = null;
  readonly #movedInParts = new Map<number, boolean>();
  constructor(scope: RegistryFollowingScope) {
    scope.signal.throwIfAborted();
    if (!Number.isSafeInteger(scope.rootId) || scope.rootId < 1) invalid();
    this.#bytes = registryFollowingBytes(scope.catalog, scope.frames);
    if (!scope.charge.allocate(this.#bytes))
      throw new RangeError("Follow metadata must be admitted");
    this.#scope = scope;
    try {
      this.#record = new Uint8Array(128);
      let keys = 0;
      for (const table of scope.catalog.tables)
        for (const fk of table.foreignKeys) if (updateAction(fk) === "follow") keys++;
      this.#keys = new Float64Array(keys);
      let at = 0;
      for (const table of scope.catalog.tables)
        for (const fk of table.foreignKeys)
          if (updateAction(fk) === "follow") this.#keys[at++] = fk.id;
      this.#keys.sort();
      for (let n = 0; n < (scope.frames ?? 3); n++)
        this.#groups.push({ command: null, heads: new Float64Array(keys) });
    } catch (error) {
      scope.charge.free(this.#bytes);
      this.#scope = null;
      throw error;
    }
  }
  private get scope(): RegistryFollowingScope {
    return this.#scope ?? invalid();
  }
  /** Whether the actions of a parent row must run before the triggers of that row and of later ones. */
  get #isInTurn(): boolean {
    return (this.#meetsMoves ??= this.scope.meetsMoves?.() ?? false);
  }
  /**
   * What an UPDATE of a parent key does to the children of `fk`: a key that follows does so for all
   * parent rows at once, or as CASCADE, row by row, where a trigger body can tell.
   */
  updateActionOf(child: TableDef, fk: ForeignKeyDef): ForeignKeyDef["onUpdate"] {
    const action = updateActionOf(child, fk);
    return action === "follow" && (this.#isInTurn || this.#isMovedInParts(fk)) ? "cascade" : action;
  }
  #isMovedInParts(fk: ForeignKeyDef): boolean {
    let known = this.#movedInParts.get(fk.id);
    if (known === undefined) this.#movedInParts.set(fk.id, (known = this.#movesInParts(fk)));
    return known;
  }
  /**
   * Whether two foreign keys of the parent write the key that `fk` references, or one whose own key
   * moves so. Its children then go along with each: found once for the whole statement, they would miss
   * the key between the two.
   */
  #movesInParts(fk: ForeignKeyDef, below: ReadonlySet<number> = new Set()): boolean {
    if (below.has(fk.id)) return false;
    const parent = this.scope.catalog.table(fk.parentTableId) ?? invalid(),
      { columnIds } = parent.indexes.find(({ id }) => id === fk.parentIndexId) ?? invalid(),
      writers = parent.foreignKeys.filter(
        (key) => !asks(updateAction(key)) && key.columnIds.some((id) => columnIds.includes(id)),
      ),
      seen = new Set([...below, fk.id]);
    return writers.length > 1 || writers.some((key) => this.#movesInParts(key, seen));
  }
  /**
   * The keys of a table that a row must leave before another one takes them: those with actions that
   * write children which a trigger body can meet. `deletes`: the statement may delete a row and give
   * its key to another one, so the actions of the DELETE have an order too, whatever key they go by.
   */
  passedKeys(tableId: number, deletes: boolean): readonly number[] {
    if (!this.#isInTurn) return [];
    const keys = this.scope.catalog.tables.flatMap((child) =>
      child.foreignKeys.flatMap((fk) =>
        fk.parentTableId === tableId && (deletes || !asks(this.updateActionOf(child, fk)))
          ? [fk.parentIndexId]
          : [],
      ),
    );
    return [...new Set(keys)];
  }
  #check(signal?: AbortSignal): void {
    if (this.#closed) invalid();
    this.scope.signal.throwIfAborted();
    signal?.throwIfAborted();
    if (this.#failure) throw this.#failure.reason;
  }
  #work<T>(signal: AbortSignal, run: (signal: AbortSignal) => Promise<T>): Promise<T> {
    this.#check(signal);
    if (this.#pending) invalid();
    // Linked for this work only (next/signals.ts): an `AbortSignal.any` per row on the scope's
    // long-lived signal costs Node a cleanup pass over every earlier one.
    // Released on every exit, and the outcome checked against the sources (`withLinkedSignal`).
    const work = withLinkedSignal([signal, this.scope.signal, this.#stop.signal], run).catch(
      (reason: unknown) => {
        this.#failure = { reason };
        throw reason;
      },
    );
    const pending = work.finally(() => {
      if (this.#pending === pending) this.#pending = null;
    });
    this.#pending = pending;
    return pending;
  }
  #foreignKey(entry: ReferentialEntry): { child: TableDef; fk: ForeignKeyDef } {
    if (
      entry.kind !== "follow" ||
      entry.event !== "parentUpdate" ||
      entry.images.spoolId !== this.scope.rootId
    )
      invalid();
    for (const child of this.scope.catalog.tables)
      for (const fk of child.foreignKeys)
        if (fk.id === entry.fkId) {
          if (updateAction(fk) !== "follow") invalid();
          return { child, fk };
        }
    return invalid();
  }
  async #read(entry: ReferentialEntry, signal: AbortSignal): Promise<RowTargetRange | null> {
    const record = this.#record ?? invalid();
    const found = await this.scope.directory.get(FOLLOWING, entry.id, record);
    this.#check(signal);
    if (!found) return null;
    const view = viewOf(record),
      { child, fk } = this.#foreignKey(entry);
    if (
      view.getFloat64(0, true) !== this.scope.rootId ||
      view.getFloat64(8, true) !== entry.id ||
      view.getFloat64(16, true) !== entry.commandId ||
      view.getFloat64(24, true) !== entry.frameId ||
      view.getFloat64(32, true) !== entry.fkId ||
      view.getFloat64(40, true) !== entry.images.row ||
      view.getFloat64(64, true) !== fk.parentTableId ||
      view.getFloat64(72, true) !== child.id ||
      view.getFloat64(80, true) !== child.schemaVersion ||
      view.getInt8(88) !== entry.triggerBudget
    )
      corrupt();
    const from = view.getFloat64(48, true),
      count = view.getFloat64(56, true);
    if (
      !Number.isSafeInteger(from) ||
      from < 1 ||
      !Number.isSafeInteger(count) ||
      count < 0 ||
      !Number.isSafeInteger(from + count)
    )
      corrupt();
    return { spoolId: this.scope.rootId, from, count };
  }
  #groupSlot(command: CommandToken) {
    let slot = this.#groups.find((slot) => slot.command?.id === command.id);
    if (!slot) {
      slot = this.#groups.find(
        (slot) => !slot.command || !this.scope.commands.active(slot.command),
      );
      if (!slot) invalid();
      slot.command = command;
      slot.heads.fill(0);
    }
    return slot;
  }
  #keyIndex(fkId: number) {
    const keys = this.#keys ?? invalid();
    let lo = 0,
      hi = keys.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if ((keys[mid] ?? Infinity) < fkId) lo = mid + 1;
      else hi = mid;
    }
    if (keys[lo] !== fkId) invalid();
    return lo;
  }
  async #packet(id: number, signal: AbortSignal) {
    const record = this.#record ?? invalid();
    if (!(await this.scope.directory.get(FOLLOWING, id, record))) invalid();
    this.#check(signal);
    const view = viewOf(record);
    if (view.getFloat64(0, true) !== this.scope.rootId || view.getFloat64(8, true) !== id)
      corrupt();
    return view;
  }
  /** After newly accepted primary rows pass uniqueness and before their AFTER drain.
   * Every new follow range is sealed before any RI writer runs. Subsequent checkpoints
   * visit NEW accepted rows only; re-probing an old key after follow writes is wrong.
   * The children of a key that its row left late (`#leftLate`) are recorded here too, whatever its
   * action does with them: from the first action on, the key has the children of both rows.
   * A deleted row whose key another one took leaves children that its action is to change, but the
   * key has those of the other row too: refused, as by transaction.ts `#refuseReusedKeys`.
   * `own`: the rows are those the statement itself wrote, not its actions. Only then it is refused
   * where its actions may write one column over two paths (crossed-keys.ts). */
  prepare(command: CommandToken, signal: AbortSignal, own = false): Promise<void> {
    return this.#work(signal, async (stop) => {
      if (command.rootId !== this.scope.rootId) invalid();
      let first = true;
      const crossed = own && doKeysShare(this.scope.catalog) ? new CrossedRows(this.scope) : null;
      await this.scope.commands.verify(
        command,
        "followTargets",
        async (row, inner) => {
          for await (const entry of this.scope.commands.rowReferentialEntries(
            command,
            row.images,
          )) {
            this.#check(inner);
            if (entry.event === "parentUpdate") {
              if (crossed !== null) {
                await crossed.add(row, this.#parentKey(entry).fk.parentIndexId, inner);
                this.#check(inner);
              }
              this.#changed.add(entry.fkId);
              const refusal = this.#unordered.get(entry.fkId);
              if (refusal) throw refusal;
            }
            if (entry.kind !== "follow") {
              if (entry.event === "parentDelete" && entry.kind !== "noAction") {
                await this.#keyTaken(entry, row, inner);
                if (own && this.#getsDefault(entry, row))
                  await this.#reserve(entry, row, null, inner, true);
              }
              if (entry.event === "parentUpdate" && entry.kind !== "noAction")
                if (await this.#leftLate(entry, row, first, inner)) {
                  await this.#reserve(entry, row, null, inner);
                  if (entry.kind === "cascade") this.#moves(entry, 1);
                }
              continue;
            }
            const { child, fk } = this.#foreignKey(entry);
            if (fk.parentTableId !== row.tableId || row.event !== "update") invalid();
            if (await this.#read(entry, inner)) continue;
            const range =
              entry.targets ??
              (await this.scope.checks.captureChildren(
                row,
                child.id,
                fk.id,
                this.scope.targets,
                inner,
              ));
            this.#check(inner);
            if (
              range.spoolId !== this.scope.rootId ||
              !Number.isSafeInteger(range.from) ||
              range.from < 1 ||
              !Number.isSafeInteger(range.count) ||
              range.count < 0
            )
              invalid();
            const slot = this.#groupSlot(command),
              key = this.#keyIndex(fk.id),
              saved = slot.heads[key] ?? 0,
              leader = saved === 0 ? entry.id : saved,
              record = this.#record ?? invalid(),
              view = viewOf(record);
            record.fill(0);
            view.setFloat64(0, this.scope.rootId, true);
            view.setFloat64(8, entry.id, true);
            view.setFloat64(16, entry.commandId, true);
            view.setFloat64(24, entry.frameId, true);
            view.setFloat64(32, entry.fkId, true);
            view.setFloat64(40, entry.images.row, true);
            view.setFloat64(48, range.from, true);
            view.setFloat64(56, range.count, true);
            view.setFloat64(64, fk.parentTableId, true);
            view.setFloat64(72, child.id, true);
            view.setFloat64(80, child.schemaVersion, true);
            view.setInt8(88, entry.triggerBudget);
            view.setFloat64(104, leader, true);
            if (leader === entry.id) view.setFloat64(112, entry.id, true);
            await this.scope.directory.put(FOLLOWING, entry.id, record);
            this.#check(inner);
            if (leader === entry.id) slot.heads[key] = entry.id;
            else {
              const first = await this.#packet(leader, inner),
                tail = first.getFloat64(112, true);
              if (
                first.getFloat64(16, true) !== command.id ||
                first.getFloat64(32, true) !== fk.id ||
                first.getUint8(120) !== 0
              )
                corrupt();
              const last = await this.#packet(tail, inner);
              last.setFloat64(96, entry.id, true);
              await this.scope.directory.put(FOLLOWING, tail, record);
              const head = await this.#packet(leader, inner);
              head.setFloat64(112, entry.id, true);
              await this.scope.directory.put(FOLLOWING, leader, record);
              this.#check(inner);
            }
            if (await this.#leftLate(entry, row, first, inner))
              await this.#reserve(entry, row, range, inner);
          }
          first = false;
        },
        stop,
      );
      crossed?.check();
    });
  }
  /** A row of the table was written. */
  wrote(tableId: number): void {
    this.#written.add(tableId);
  }
  /**
   * What the key of a deleted row calls for where another row holds it now. With children, the
   * statement is refused, by RESTRICT in its own turn. Children that come to the key with the other
   * row are not this action's: they come with ON UPDATE CASCADE only.
   */
  async #keyTaken(
    entry: ReferentialEntry,
    row: AcceptedCommandRow,
    signal: AbortSignal,
  ): Promise<void> {
    if (!this.#written.has(row.tableId)) return;
    const { catalog, checks, targets } = this.scope,
      { child, fk } = this.#parentKey(entry),
      holder = await checks.parentKeyHolder(row, fk.parentIndexId, signal);
    this.#check(signal);
    if (holder === null) return;
    const range = await checks.captureChildren(row, child.id, fk.id, targets, signal);
    this.#check(signal);
    if (range.count > 0 && entry.kind !== "restrict")
      throw reusedKeyRefusal(catalog.table(row.tableId) ?? invalid(), child);
    if (["cascade", "follow"].includes(updateAction(fk)))
      await this.#reserve(entry, row, range, signal);
  }
  /**
   * Whether a MERGE deleted `row` and wrote others, and an action may then give a child the default
   * of its column. If that is the key of `row`, the child is not one of `row`: a join has no order of
   * rows, so the deleted ones act as if they came first.
   */
  #getsDefault(entry: ReferentialEntry, row: AcceptedCommandRow): boolean {
    const { child, fk } = this.#parentKey(entry);
    return (
      this.#written.has(row.tableId) &&
      child.foreignKeys.some(
        (key) =>
          updateAction(key) === "setDefault" &&
          key.columnIds.some((id) => fk.columnIds.includes(id)),
      )
    );
  }
  /** Resolve active origin first; stale IDs cannot read a binding from an earlier command. */
  require(id: number, signal: AbortSignal): Promise<RowTargetRange> {
    return this.#work(signal, async (stop) => {
      const entry = await this.scope.commands.resolveReferential(id);
      this.#check(stop);
      this.#foreignKey(entry);
      return (await this.#read(entry, stop)) ?? invalid();
    });
  }
  /** Whether this entry moves the children of its group: the first one to have its turn does. */
  async startsGroup(id: number, signal: AbortSignal): Promise<boolean> {
    return (await this.#groupOf(id, signal)) !== null;
  }
  /** Null once the group has moved. */
  #groupOf(id: number, signal: AbortSignal) {
    return this.#work(signal, async (stop) => {
      const entry = await this.scope.commands.resolveReferential(id);
      this.#foreignKey(entry);
      if (!(await this.#read(entry, stop))) invalid();
      const own = await this.#packet(id, stop),
        leader = own.getFloat64(104, true),
        head = await this.#packet(leader, stop);
      if (head.getUint8(120) === 1) return null;
      if (head.getUint8(120) !== 0 || head.getFloat64(104, true) !== leader) corrupt();
      return { leader, tail: head.getFloat64(112, true), command: entry.commandId, fk: entry.fkId };
    });
  }
  /** One omitted-update follow group is a statement-end uniqueness unit. Packets and
   * captured original targets spill in shared storage; no per-row resident list exists. */
  async *group(id: number, signal: AbortSignal): AsyncIterable<ReferentialEntry> {
    const start = await this.#groupOf(id, signal);
    if (!start) return;
    let cursor = start.leader;
    for (;;) {
      const item = await this.#work(signal, async (stop) => {
        const entry = await this.scope.commands.resolveReferential(cursor);
        if (entry.commandId !== start.command || entry.fkId !== start.fk) corrupt();
        this.#foreignKey(entry);
        const view = await this.#packet(cursor, stop);
        if (view.getFloat64(104, true) !== start.leader) corrupt();
        return { entry, next: view.getFloat64(96, true) };
      });
      yield item.entry;
      if (cursor === start.tail) break;
      if (!Number.isSafeInteger(item.next) || item.next <= cursor) corrupt();
      cursor = item.next;
    }
  }
  /** Scalar input handles use the shared directory; whole-group OLD payloads never form
   * a resident list or one file per parent. All seals precede the first group mutation. */
  bindChildInput(id: number, input: NativeChildInputRef, signal: AbortSignal): Promise<void> {
    return this.#work(signal, async (stop) => {
      const entry = await this.scope.commands.resolveReferential(id),
        { child } = this.#foreignKey(entry);
      if (!(await this.#read(entry, stop))) invalid();
      if (input.rootId !== this.scope.rootId || !Number.isSafeInteger(input.id) || input.id < 1)
        invalid();
      const record = this.#record ?? invalid();
      if (await this.scope.directory.get(FOLLOW_INPUT, id, record)) invalid();
      this.#check(stop);
      record.fill(0);
      const view = viewOf(record);
      view.setFloat64(0, this.scope.rootId, true);
      view.setFloat64(8, id, true);
      view.setFloat64(16, entry.commandId, true);
      view.setFloat64(24, entry.fkId, true);
      view.setFloat64(32, child.id, true);
      view.setFloat64(40, child.schemaVersion, true);
      view.setFloat64(48, input.id, true);
      await this.scope.directory.put(FOLLOW_INPUT, id, record);
      this.#check(stop);
    });
  }
  childInput(id: number, signal: AbortSignal): Promise<NativeChildInputRef> {
    return this.#work(signal, async (stop) => {
      const entry = await this.scope.commands.resolveReferential(id),
        { child } = this.#foreignKey(entry),
        record = this.#record ?? invalid();
      if (!(await this.scope.directory.get(FOLLOW_INPUT, id, record))) invalid();
      this.#check(stop);
      const view = viewOf(record);
      if (
        view.getFloat64(0, true) !== this.scope.rootId ||
        view.getFloat64(8, true) !== id ||
        view.getFloat64(16, true) !== entry.commandId ||
        view.getFloat64(24, true) !== entry.fkId ||
        view.getFloat64(32, true) !== child.id ||
        view.getFloat64(40, true) !== child.schemaVersion
      )
        corrupt();
      const input = view.getFloat64(48, true);
      if (!Number.isSafeInteger(input) || input < 1) corrupt();
      return { rootId: this.scope.rootId, id: input };
    });
  }
  /** A follow edge rewrites an original child at most once in its containing command.
   * Later RI rows may name newer physical versions of the same origin. The shared paged
   * bitmap prevents re-follow cycles without retaining a Set or a file per action. */
  testAndSetFollowTarget(id: number, originalId: number, signal: AbortSignal): Promise<boolean> {
    return this.#work(signal, async (stop) => {
      if (!Number.isSafeInteger(originalId) || originalId < 0) invalid();
      const entry = await this.scope.commands.resolveReferential(id);
      this.#foreignKey(entry);
      const record = this.#record ?? invalid(),
        found = await this.scope.directory.get(
          FOLLOW_TARGET_NAMESPACE,
          entry.fkId,
          record,
          entry.commandId,
        );
      this.#check(stop);
      let namespace: number;
      const view = viewOf(record);
      if (found) {
        namespace = view.getFloat64(0, true);
        if (
          !Number.isSafeInteger(namespace) ||
          namespace < 1 ||
          view.getFloat64(8, true) !== entry.fkId ||
          view.getFloat64(16, true) !== entry.commandId ||
          view.getFloat64(24, true) !== this.scope.rootId
        )
          corrupt();
      } else {
        if (!Number.isSafeInteger(this.#nextVisited + 1)) invalid();
        namespace = ++this.#nextVisited;
        record.fill(0);
        view.setFloat64(0, namespace, true);
        view.setFloat64(8, entry.fkId, true);
        view.setFloat64(16, entry.commandId, true);
        view.setFloat64(24, this.scope.rootId, true);
        await this.scope.directory.put(
          FOLLOW_TARGET_NAMESPACE,
          entry.fkId,
          record,
          entry.commandId,
        );
        this.#check(stop);
      }
      const block = Math.floor(originalId / 1024),
        bit = originalId % 1024,
        byte = Math.floor(bit / 8),
        mask = 1 << (bit % 8);
      await this.scope.directory.get(FOLLOW_TARGET_BITMAP, block, record, namespace);
      this.#check(stop);
      const seen = ((record[byte] ?? 0) & mask) !== 0;
      if (!seen) {
        record[byte] = (record[byte] ?? 0) | mask;
        await this.scope.directory.put(FOLLOW_TARGET_BITMAP, block, record, namespace);
        this.#check(stop);
      }
      return seen;
    });
  }
  /** The foreign key of a parent action, of any mode. */
  #parentKey(entry: ReferentialEntry): { child: TableDef; fk: ForeignKeyDef } {
    for (const child of this.scope.catalog.tables)
      for (const fk of child.foreignKeys) if (fk.id === entry.fkId) return { child, fk };
    return invalid();
  }
  /**
   * Whether another key of `child` writes a column of `fk` out of row order. The actions of a key
   * that follows run for all parent rows at once, so the actions they lead to are not in the order
   * of the rows either: such a key, or one above it, is enough.
   */
  #outOfOrder(child: TableDef, fk: ForeignKeyDef): boolean {
    const others = child.foreignKeys.filter(
      (other) => other.id !== fk.id && other.columnIds.some((id) => fk.columnIds.includes(id)),
    );
    if (others.length === 0) return false;
    const above = new Set<number>(),
      keys = [...others, fk].map((key) => ({ table: child, key }));
    for (const { table, key } of keys) {
      if (this.updateActionOf(table, key) === "follow") return true;
      if (above.has(key.parentTableId)) continue;
      above.add(key.parentTableId);
      const parent = this.scope.catalog.table(key.parentTableId) ?? invalid();
      for (const next of parent.foreignKeys) keys.push({ table: parent, key: next });
    }
    return false;
  }
  /**
   * Whether another row took the key that `row` left before `row` left it. PostgreSQL refuses such
   * a statement (23505). In all others, the children of a key are read when its action runs, as in
   * PostgreSQL. (Except where the actions are not in row order, `#outOfOrder`, and children may
   * come to any key: PostgreSQL has no key that follows.) `first`: the first row of its step. A key is
   * left late there only if one was before, by a row of a parent.
   */
  async #leftLate(
    entry: ReferentialEntry,
    row: AcceptedCommandRow,
    first: boolean,
    signal: AbortSignal,
  ): Promise<boolean> {
    const { child, fk } = this.#parentKey(entry),
      { checks, catalog } = this.scope,
      outOfOrder = entry.kind !== "follow" && this.#outOfOrder(child, fk),
      others = this.#crossed(child, fk),
      parent = catalog.table(row.tableId) ?? invalid();
    // (RESTRICT writes no child.)
    if (!first && entry.kind !== "restrict" && this.#isInTurn) {
      const holder = await checks.parentKeyHolder(row, fk.parentIndexId, signal);
      this.#check(signal);
      if (holder !== null && holder < (row.newRowId ?? invalid())) throw earlyKeyRefusal(parent);
    }
    if (outOfOrder && others.length === 0) return true;
    if (!outOfOrder && first && !this.#leftLateOnce) return false;
    for (const key of this.#taken(parent, child, fk, entry.kind === "cascade")) {
      const holder = await checks.parentKeyHolder(row, key.id, signal);
      this.#check(signal);
      // Row IDs ascend in the order the versions are written.
      if (holder === null || holder >= (row.newRowId ?? invalid())) continue;
      for (const other of others) await this.#meets(row, fk, other, signal);
      // It must hold the key until the action of `row` has run. Where an action may write it again,
      // the statement is refused, as by PostgreSQL.
      // (A trigger may well write another column of the parent.)
      if (!outOfOrder && !this.#keyWrittenOnce(parent, key, false))
        throw await checks.takenKeyRefusal(row, key.id, signal);
      return true;
    }
    return outOfOrder;
  }
  /**
   * The keys of `parent` that are left late for `fk`: the one it references and, if it `moves` the
   * children along, any that alone gives a unique key of the child its value.
   */
  #taken(parent: TableDef, child: TableDef, fk: ForeignKeyDef, moves: boolean): IndexDef[] {
    const key = parent.indexes.find(({ id }) => id === fk.parentIndexId) ?? invalid();
    if (!moves || fk.columnIds.length === 1) return [key];
    const parts = child.indexes
      .filter(({ unique }) => unique)
      .map(({ columnIds }) =>
        key.columnIds.filter((_, n) => columnIds.includes(fk.columnIds[n] ?? -1)),
      );
    return parent.indexes.filter(
      (index) =>
        index === key ||
        (index.unique && parts.some((part) => index.columnIds.every((id) => part.includes(id)))),
    );
  }
  /**
   * The other foreign keys of `child` that may find a child of `fk` by another row of its parent table:
   * they share a column, and take it from another one. (Where both move the children along, these end
   * with one of the two rows.)
   */
  #crossed(child: TableDef, fk: ForeignKeyDef): readonly Crossing[] {
    const known = this.#crossings.get(fk.id);
    if (known) return known;
    const moves = (key: ForeignKeyDef): boolean =>
      ["follow", "cascade"].includes(updateAction(key));
    const crossings = child.foreignKeys.flatMap((other): Crossing[] => {
      const shared = other.columnIds.filter((id) => fk.columnIds.includes(id));
      if (
        other.id === fk.id ||
        other.parentTableId !== fk.parentTableId ||
        shared.length === 0 ||
        (moves(fk) && moves(other))
      )
        return [];
      const mine = this.#sources(fk, shared),
        theirs = this.#sources(other, shared),
        { indexes } = this.scope.catalog.table(fk.parentTableId) ?? invalid(),
        // With a unique key of the parent in the shared columns, only one row has their values.
        keys = indexes
          .filter((index) => index.unique && index.columnIds.every((id) => theirs.includes(id)))
          .map(({ id: indexId, columnIds }) => ({
            indexId,
            columnIds,
            same: columnIds.map((id) => mine[theirs.indexOf(id)] ?? invalid()),
          }));
      return keys.some(({ columnIds, same }) => columnIds.every((id, n) => id === same[n]))
        ? []
        : [{ id: other.id, key: keys[0] ?? null }];
    });
    this.#crossings.set(fk.id, crossings);
    return crossings;
  }
  /** The columns of its parent that `fk` takes `columnIds` from. */
  #sources(fk: ForeignKeyDef, columnIds: readonly number[]): Array<number | undefined> {
    const parent = this.scope.catalog.table(fk.parentTableId) ?? invalid(),
      key = parent.indexes.find(({ id }) => id === fk.parentIndexId) ?? invalid();
    return columnIds.map((id) => key.columnIds[fk.columnIds.indexOf(id)]);
  }
  /**
   * `row` left its key for `fk` after another row took it, so its actions belong before those of that
   * one, and they run after them. That is made up for by what `#reserve` records, for `fk` alone: where
   * a child of `row` may be one of another row by the foreign key `id`, and that key changes too, the
   * statement is refused, as by PostgreSQL in this order of rows.
   */
  async #meets(
    row: AcceptedCommandRow,
    fk: ForeignKeyDef,
    { id, key }: Crossing,
    signal: AbortSignal,
  ): Promise<void> {
    const { checks } = this.scope;
    if (key !== null && (await checks.hadInBoth(row, key.indexId, key.same, signal))) return;
    this.#check(signal);
    const refusal = await checks.takenKeyRefusal(row, fk.parentIndexId, signal);
    if (this.#changed.has(id)) throw refusal;
    this.#unordered.set(id, refusal);
  }
  #moves(entry: ReferentialEntry, by: 1 | -1): void {
    const { child } = this.#parentKey(entry);
    if (this.#staysApart(child)) this.#toMove.set(child.id, (this.#toMove.get(child.id) ?? 0) + by);
  }
  /**
   * Whether two rows of `table` may hold one key for a while and still keep their own children. A
   * row that took a key must hold it until the row before it leaves (`#leftLate` looks for it), so
   * each unique key there, and in every table that follows it, is written once.
   */
  #staysApart(table: TableDef): boolean {
    let apart = this.#apart.get(table.id);
    if (apart !== undefined) return apart;
    const { tables } = this.scope.catalog,
      below = new Set([table]);
    // (The walk meets what it adds.)
    for (const parent of below)
      for (const child of tables)
        if (
          child.foreignKeys.some((fk) => fk.parentTableId === parent.id && !asks(updateAction(fk)))
        )
          below.add(child);
    apart = [...below].every((each) => this.#isWrittenOnce(each));
    this.#apart.set(table.id, apart);
    return apart;
  }
  /**
   * Whether foreign-key actions write the columns of each unique key of `table` at most once in a
   * row, and no trigger does. A write of other columns leaves the row with its key: that of a table
   * that references itself, for one, which changes the reference and not the key.
   */
  #isWrittenOnce(table: TableDef): boolean {
    return table.indexes.every(
      (index) => !index.unique || this.#keyWrittenOnce(table, index, true),
    );
  }
  /**
   * The same for one unique key; with `noTrigger`, triggers count too. `below`: the tables whose
   * keys take their value from this one. Several foreign keys count as one where they take the value
   * from the same columns: once the first has moved a row, the others do not find it. And no one looks
   * for the holder of a key that nothing references: any of them may write that.
   */
  #keyWrittenOnce(
    table: TableDef,
    index: IndexDef,
    noTrigger: boolean,
    below: readonly number[] = [],
  ): boolean {
    const { catalog, writes } = this.scope,
      writers = table.foreignKeys.filter(
        (fk) =>
          (!asks(fk.onDelete) || !asks(updateAction(fk))) &&
          writes?.(fk.parentTableId) !== false &&
          fk.columnIds.some((id) => index.columnIds.includes(id)),
      ),
      tables = [...below, table.id];
    if (
      noTrigger &&
      catalog.triggers.some(({ statements }) =>
        statements.some(({ targetTableId }) => targetTableId === table.id),
      )
    )
      return false;
    const sources = writers.map((fk) =>
      [fk.parentTableId, ...this.#sources(fk, index.columnIds)].join(),
    );
    if (
      sources.some((source) => source !== sources[0]) &&
      catalog.tables.some(({ foreignKeys }) =>
        foreignKeys.some((fk) => fk.parentTableId === table.id && fk.parentIndexId === index.id),
      )
    )
      return false;
    // The statement itself may write a table it meets again.
    return writers.every((fk) => {
      const parent = catalog.table(fk.parentTableId) ?? invalid(),
        key = parent.indexes.find(({ id }) => id === fk.parentIndexId) ?? invalid();
      return !tables.includes(parent.id) && this.#keyWrittenOnce(parent, key, noTrigger, tables);
    });
  }
  /** Whether rows of `tableId` may hold a key that another one is still to leave: its unique keys
   * are not to be checked yet. */
  movesPending(tableId: number): boolean {
    return (this.#toMove.get(tableId) ?? 0) > 0;
  }
  /**
   * Records the children of the key `row` left as those of `entry`, until it has run. `only`: it
   * never acts on others, which are refused if no row holds the key.
   */
  async #reserve(
    entry: ReferentialEntry,
    row: AcceptedCommandRow,
    captured: RowTargetRange | null,
    signal: AbortSignal,
    only = false,
  ): Promise<void> {
    const { child, fk } = this.#parentKey(entry),
      { checks, directory, targets } = this.scope,
      record = this.#record ?? invalid(),
      range = captured ?? (await checks.captureChildren(row, child.id, fk.id, targets, signal));
    for await (const { originalId } of targets.rows(range, signal)) {
      if ((await this.#heir(entry, row, originalId, signal)) === "other") continue;
      record.fill(0);
      const view = viewOf(record);
      view.setFloat64(0, this.scope.rootId, true);
      view.setFloat64(8, entry.id, true);
      await directory.put(LATE_CHILD, originalId, record, fk.id);
      this.#check(signal);
    }
    record.fill(0);
    const view = viewOf(record);
    view.setFloat64(0, this.scope.rootId, true);
    view.setFloat64(8, row.images.row, true);
    view.setFloat64(16, row.tableId, true);
    view.setUint8(25, Number(only));
    await directory.put(LATE_KEY, entry.id, record);
    this.#check(signal);
    this.#leftLateOnce = true;
  }
  /** Whose child this is: this action's, that of another action still to run for the same key, or
   * of no action that `#reserve` recorded. */
  async #heir(
    entry: ReferentialEntry,
    parent: ParentRow,
    originalId: number,
    signal: AbortSignal,
  ): Promise<"own" | "other" | "none"> {
    if (!this.#leftLateOnce) return "none";
    const record = this.#record ?? invalid(),
      view = viewOf(record),
      { rootId, directory, checks } = this.scope,
      found = await directory.get(LATE_CHILD, originalId, record, entry.fkId);
    this.#check(signal);
    if (!found) return "none";
    const id = view.getFloat64(8, true);
    if (view.getFloat64(0, true) !== rootId) corrupt();
    if (id === entry.id) return "own";
    const named = await directory.get(LATE_KEY, id, record);
    this.#check(signal);
    if (!named || view.getFloat64(0, true) !== rootId) corrupt();
    if (view.getUint8(24) !== 0) return "none";
    const other = {
        tableId: view.getFloat64(16, true),
        images: { spoolId: rootId, row: view.getFloat64(8, true) },
      },
      same = await checks.sameParentKeyLeft(
        other,
        parent,
        this.#parentKey(entry).fk.parentIndexId,
        signal,
      );
    this.#check(signal);
    return same ? "other" : "none";
  }
  /**
   * Whether the child, which holds the key that `parent` left, is one of `parent`. Unique keys are
   * checked when the statement ends, so another row may hold that key already, and its children
   * have it too once its own action has run.
   */
  actsOn(
    entry: ReferentialEntry,
    parent: ParentRow,
    originalId: number,
    signal: AbortSignal,
  ): MaybePromise<boolean> {
    if (!this.#leftLateOnce) return true;
    return this.#work(signal, async (stop) => {
      const heir = await this.#heir(entry, parent, originalId, stop);
      if (heir !== "none") return heir === "own";
      const { checks, directory } = this.scope,
        record = this.#record ?? invalid(),
        late = await directory.get(LATE_KEY, entry.id, record);
      this.#check(stop);
      if (!late) return true;
      const only = viewOf(record).getUint8(25) !== 0,
        // A child that came to the key later stays with the row that holds it, if one still does.
        { child, fk } = this.#parentKey(entry),
        holder = await checks.parentKeyHolder(parent, fk.parentIndexId, stop);
      this.#check(stop);
      if (holder === null && only) throw await checks.missingParentRefusal(child, fk, parent, stop);
      return holder === null;
    });
  }
  /** The action has run: what references its key from here on is not its own. */
  settle(entry: ReferentialEntry, signal: AbortSignal): MaybePromise<void> {
    if (!this.#leftLateOnce) return;
    return this.#work(signal, async (stop) => {
      const record = this.#record ?? invalid(),
        late = await this.scope.directory.get(LATE_KEY, entry.id, record);
      this.#check(stop);
      if (!late || viewOf(record).getUint8(24) === 1) return;
      viewOf(record).setUint8(24, 1);
      await this.scope.directory.put(LATE_KEY, entry.id, record);
      this.#check(stop);
      if (entry.kind === "cascade" && entry.event === "parentUpdate") this.#moves(entry, -1);
    });
  }
  completeGroup(id: number, signal: AbortSignal): Promise<void> {
    return this.#work(signal, async (stop) => {
      const entry = await this.scope.commands.resolveReferential(id);
      this.#foreignKey(entry);
      if (!(await this.#read(entry, stop))) invalid();
      const own = await this.#packet(id, stop),
        leader = own.getFloat64(104, true),
        head = await this.#packet(leader, stop);
      if (
        head.getFloat64(104, true) !== leader ||
        head.getFloat64(16, true) !== entry.commandId ||
        head.getFloat64(32, true) !== entry.fkId ||
        head.getUint8(120) > 1
      )
        corrupt();
      head.setUint8(120, 1);
      await this.scope.directory.put(FOLLOWING, leader, this.#record ?? invalid());
      const slot = this.#groups.find((slot) => slot.command?.id === entry.commandId),
        key = this.#keyIndex(entry.fkId);
      if (slot?.heads[key] === leader) slot.heads[key] = 0;
      this.#check(stop);
    });
  }
  close(): Promise<void> {
    return (this.#closing ??= (async () => {
      this.#closed = true;
      this.#stop.abort(new Error("Native follow inputs closed"));
      await this.#pending?.catch(() => undefined);
      this.#record = null;
      this.#keys = null;
      this.#groups = [];
      this.#failure = null;
      this.scope.charge.free(this.#bytes);
      this.#scope = null;
    })());
  }
}
