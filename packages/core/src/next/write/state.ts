/**
 * The write path's in-memory state as views see it: immutable `TableView`s collected in a
 * `WriteState`, replaced copy-on-write whenever a table's segment list changes (a memtable freezes,
 * a flush publishes). A snapshot captures one `WriteState` reference: pinning is O(1).
 *
 * Mutable parts a captured view may still observe are append-only and seq-qualified, so a view's
 * bound hides everything newer: memtable rows and marks, key deltas, and `GroupDeletes`.
 */
import type { Space, SpacePin } from "../access/space.js";
import type { MaybePromise } from "../access/key-index.js";
import type { BlobRef, GroupRoot, ManifestRoot, RunRef } from "../format/manifest.js";
import type { GroupDirectory } from "./groups.js";
import type { Held } from "../format/reachable.js";
import type { ByteBudget } from "../storage/extents.js";
import type { Memtable } from "./memtable.js";
import type { RunReader } from "./runs.js";
import type { PinSet, PinSpace } from "../memory/governor.js";
import { VERIFY_CACHED_BYTES } from "../storage/verify-cached.js";
import { residentEpoch } from "./resident-epoch.js";
import { UNCHARGED, type Charge } from "./bytes.js";
import { MarkTable } from "./mark-table.js";

/**
 * Deletions of rows in durable groups: group id → position → seq. One instance per table for the
 * write path's life, shared by every view: a view reads the entries with
 * `foldedThrough < seq ≤ bound` (older ones are in its root's bitmaps), so a publish that folds
 * entries into bitmaps never changes what an older view sees.
 */
export class GroupDeletes {
  /** Group id → its marks, each table explicitly sized and charged (`MarkTable`). */
  readonly byGroup = new Map<number, MarkTable>();
  /**
   * Pays for the marks while they live: a group's table charges each resize before it allocates
   * and frees everything when emptied, pruned (folded into the bitmaps every reader uses) or
   * cleared. a replay of a million deletes kept 29.6 MB the governor never
   * saw; priced at 32 B a mark, `Map`s just past a growth point held 25 MB
   * more than they paid for.
   */
  readonly #charge: Charge;
  #bytes = 0;

  constructor(charge: Charge | null = null) {
    const grant = charge ?? UNCHARGED;
    this.#charge = {
      allocate: (bytes) => {
        if (!grant.allocate(bytes)) return false;
        this.#bytes += bytes;
        return true;
      },
      free: (bytes) => {
        grant.free(bytes);
        this.#bytes -= bytes;
      },
    };
  }

  /** Bytes charged for the marks held now. */
  get bytes(): number {
    return this.#bytes;
  }

  /** Marks `position` of `groupId` at `seq`; a refused resize throws `MemtableMemoryError`. */
  add(groupId: number, position: number, seq: number): void {
    let marks = this.byGroup.get(groupId);
    if (marks === undefined) {
      marks = new MarkTable(this.#charge, true);
      this.byGroup.set(groupId, marks);
    }
    try {
      marks.set(position, seq);
    } catch (error) {
      if (marks.size === 0) this.byGroup.delete(groupId);
      throw error;
    }
  }

  /** Marks `positions[from … to − 1]` of `groupId` at `seq`, updating `run.to` per mark. */
  addRun(
    groupId: number,
    positions: Uint16Array,
    from: number,
    to: number,
    seq: number,
    run: { to: number },
  ): MarkTable | undefined {
    if (from >= to) return this.byGroup.get(groupId);
    if (this.add !== defaultGroupDeletesAdd) {
      for (let k = from; k < to; k++) {
        this.add(groupId, positions[k] ?? 0, seq);
        run.to = k + 1;
      }
      return this.byGroup.get(groupId);
    }
    let marks = this.byGroup.get(groupId);
    if (marks === undefined) {
      marks = new MarkTable(this.#charge, true);
      this.byGroup.set(groupId, marks);
    }
    try {
      marks.setRun(positions, from, to, seq, run);
      return marks;
    } catch (error) {
      if (marks.size === 0) this.byGroup.delete(groupId);
      throw error;
    }
  }

  remove(groupId: number, position: number): void {
    const marks = this.byGroup.get(groupId);
    if (marks?.delete(position) === true && marks.size === 0) this.byGroup.delete(groupId);
  }

  /** Frees every mark: the table's write state is gone (dropped, or the write path closed). */
  clear(): void {
    for (const marks of this.byGroup.values()) marks.clear();
    this.byGroup.clear();
  }

  /** Restamps a mark it holds (never allocates). */
  restamp(groupId: number, position: number, seq: number): void {
    const marks = this.byGroup.get(groupId);
    if (marks?.has(position) === true) marks.set(position, seq);
  }

  /** Restamps a run of one committing transaction's marks, or every pending one. Never allocates. */
  restampRun(groupId: number, positions: Uint16Array, from: number, to: number, seq: number): void {
    const marks = this.byGroup.get(groupId);
    if (marks?.restampFew(positions, from, to, seq) === false) marks.restampAllPending(seq);
  }

  /** Positions of `groupId` deleted with `after < seq ≤ bound`. */
  between(groupId: number, after: number, bound: number): number[] {
    const marks = this.byGroup.get(groupId);
    return marks === undefined ? [] : marks.collectBetween(after, bound);
  }

  /** Forgets positions deleted with seq ≤ `through` (folded into bitmaps every reader uses). */
  prune(through: number): void {
    for (const [groupId, marks] of this.byGroup) {
      marks.prune(through);
      if (marks.size === 0) this.byGroup.delete(groupId);
    }
  }

  get size(): number {
    let size = 0;
    for (const marks of this.byGroup.values()) size += marks.size;
    return size;
  }
}

// eslint-disable-next-line @typescript-eslint/unbound-method -- identity reference for addRun fast path
const defaultGroupDeletesAdd = GroupDeletes.prototype.add;

export interface TableView {
  readonly tableId: number;
  /**
   * The storage generation of the state this view belongs to (engine.ts `TableState.generation`):
   * a TRUNCATE's empty state is a new generation. Locators and row ids are only meaningful within
   * one generation: a writer compares its input view's against its table's (transaction.ts
   * `#targets`).
   */
  readonly generation: number;
  /** Durable groups in row-id order (shared immutable chunks, refcounted by write states). */
  readonly groups: GroupDirectory;
  /** Durable runs per index id, newest first. */
  readonly runs: ReadonlyMap<number, readonly RunRef[]>;
  readonly groupDeletes: GroupDeletes;
  /** Deletions with seq ≤ this are in the groups' bitmaps. */
  readonly foldedThrough: number;
  /**
   * Groups this session published from a memtable: deletions recorded in the memtable (before or
   * during its flush) stay there, and count for the group above `foldedThrough`.
   */
  readonly groupSources: ReadonlyMap<number, Memtable>;
  /** Memtables, oldest first; the last is the live one. */
  readonly memtables: readonly Memtable[];
  /**
   * TRUNCATE (engine.ts `truncateTableState`): the storage this view replaced, which a snapshot
   * bounded below `lsn` still reads (`resolveTableView`). Pending in its transaction, `lsn` is
   * PENDING_BASE: only the transaction's own views (bound ALL) see the empty table; at commit it
   * is the commit's LSN. Dropped once no reader can be bounded below it.
   */
  readonly replaced?: { readonly view: TableView; readonly lsn: number };
}

/** The view a snapshot bounded at `bound` reads: past every TRUNCATE committed after it. */
export function resolveTableView(view: TableView, bound: number): TableView {
  let current = view;
  while (current.replaced !== undefined && bound < current.replaced.lsn)
    current = current.replaced.view;
  return current;
}

/** Positions of a group deleted with `after < seq ≤ bound`, from both delta sources. */
export function groupDeletions(view: TableView, groupId: number, bound: number): number[] {
  const out = view.groupDeletes.between(groupId, view.foldedThrough, bound);
  const source = view.groupSources.get(groupId);
  if (source !== undefined) source.deletions.collectBetween(view.foldedThrough, bound, out);
  return out;
}

/** How many positions `groupDeletions` lists, without listing them. */
export function groupDeletedCount(view: TableView, groupId: number, bound: number): number {
  const after = view.foldedThrough;
  return (
    (view.groupDeletes.byGroup.get(groupId)?.countBetween(after, bound) ?? 0) +
    (view.groupSources.get(groupId)?.deletions.countBetween(after, bound) ?? 0)
  );
}

/** Whether `groupId` has any uncommitted or newer deletions with `seq > after`. */
export function groupHasDeletesAfter(view: TableView, groupId: number, after: number): boolean {
  const marks = view.groupDeletes.byGroup.get(groupId);
  if (marks !== undefined) {
    for (const seq of marks.values()) if (seq > after) return true;
  }
  const source = view.groupSources.get(groupId);
  if (source !== undefined) {
    for (const seq of source.deletions.values()) if (seq > after) return true;
  }
  return false;
}

export interface WriteState {
  readonly root: ManifestRoot;
  readonly tables: ReadonlyMap<number, TableView>;
}

/** A release that waits for every reader from `since` to `before` (not included). */
interface Hold {
  readonly since: number;
  readonly before: number;
  readonly release: () => void;
  /** The bytes of memory its release returns, where known. */
  readonly bytes: (() => number) | undefined;
  /** Its figure moves only with the resident epoch (memoized), else it is read every time. */
  readonly resident: boolean;
  /** Its place among all holds: releases run in this order. */
  readonly order: number;
}

/** Live readers, so what a publication replaced is released once no reader that holds it is left. */
export class ReaderRegistry {
  #next = 1;
  /** Bumped on every change (a reader opened or closed, a hold added or run): `blockedBytes`'s
   * memo is valid while it stays (every waiter was re-read on every drain). */
  #version = 0;
  #memo: { version: number; epoch: number; readonly bytes: Map<string, number> } = {
    version: -1,
    epoch: -1,
    bytes: new Map(),
  };
  readonly #live = new Set<number>();
  /** Re-point holds (a pin and retained deltas) whose release has not run, in the order they came. */
  readonly #pins = new Set<Hold>();
  #holds = 0;
  /**
   * The holds that wait, by the oldest live reader that each waits for: a close looks only at those
   * of the reader that closed. Beside one long read thousands wait, and every statement closes a
   * reader (0.13 ms each with 20,000 waiting, when a close looked at them all).
   */
  readonly #waiting = new Map<number, Hold[]>();
  /** Holds that wait for no live reader and have not run yet, the first to run last. */
  #due: Hold[] = [];

  /**
   * `changed` on any change (a reader opened or closed, a hold added); `released` when what live
   * readers keep from release changed (a hold added, or a reader's close ran a hold): a waiting
   * request's bound (`blockedBytes`) and its holders' reclaim move with it. A close that runs no
   * hold changes nothing another reader keeps: no wake (point reads open and close a reader per
   * statement).
   */
  constructor(
    readonly changed?: () => void,
    readonly released?: () => void,
  ) {}

  get version(): number {
    return this.#version;
  }

  /** The id of the next reader to open. */
  get next(): number {
    return this.#next;
  }

  open(): number {
    const id = this.#next++;
    this.#version++;
    this.#live.add(id);
    this.changed?.();
    return id;
  }

  close(id: number): void {
    if (!this.#live.delete(id)) return;
    this.#version++;
    const holds = this.#waiting.get(id);
    this.#waiting.delete(id);
    if (holds !== undefined) this.#wait(holds, id + 1);
    const released = this.#drain();
    this.changed?.();
    // Only a close that released a hold changes what live readers keep from release.
    if (released > 0) this.released?.();
  }

  get count(): number {
    return this.#live.size;
  }

  /** The live readers that opened before reader `id` (`next`: before now). */
  countBefore(id: number): number {
    let count = 0;
    // Opened in the order of their ids, and a set keeps that order.
    for (const live of this.#live) {
      if (live >= id) break;
      count++;
    }
    return count;
  }

  /** Runs `release` once every reader opened before now is closed (at once if there is none).
   * `bytes` is the memory that release returns, as it stands (`blockedBytes`). `figure`:
   * `"resident"` when that figure changes only where the resident epoch moves (a memtable's charge,
   * open run readers, a state's metadata: write/resident-epoch.ts), so `blockedBytes` may keep it;
   * `"live"` (the default) when anything else can change it (a governor grant's held bytes), so it
   * is read on every call (a grant grown behind a memoized figure left a request
   * waiting for room that could not come back).
   *
   * `since` is the first reader that can hold what is released: a view never changes, so one
   * opened before a memtable was made cannot read it. The release does not wait for that reader:
   * beside one long read (`checkIntegrity`, an open cursor) the key deltas of every later memtable
   * stayed, about 400 bytes for each insert, until the writer had no memory left. */
  holdUntilOlderClose(
    release: () => void,
    bytes?: () => number,
    figure: "resident" | "live" = "live",
    since = 0,
  ): void {
    this.#version++;
    const resident = figure === "resident";
    const hold = { since, before: this.#next, release, bytes, resident, order: this.#holds++ };
    this.#pins.add(hold);
    this.#wait([hold], since);
    if (figure === "live" && bytes !== undefined) this.#liveFigures++;
    this.#drain();
    // Kept: what live readers block grew, so a waiting request's bound changed (it may now be
    // refused, or another request served); wake the owner as any change of holdings does.
    if (this.#pins.size > 0) {
      this.changed?.();
      this.released?.();
    }
  }

  /**
   * The memory the live readers `ids` keep from release: every hold that waits for one of them,
   * whichever other readers keep it too (a hold returns only once every reader it waits for
   * closes, so none of it returns while any of `ids` stays open). Each hold once.
   */
  blockedBytes(ids: Iterable<number>): number {
    const open: number[] = [];
    for (const id of ids) if (this.#live.has(id)) open.push(id);
    if (open.length === 0) return 0;
    // Depends on the live readers asked for alone: memoized by them until anything changes. A
    // hold's bytes are a live figure (a memtable's charge, open run readers, a state's metadata):
    // the memo is kept under the resident epoch too, which each of those moves (resident-epoch.ts).
    const epoch = residentEpoch();
    if (this.#memo.version !== this.#version || this.#memo.epoch !== epoch)
      this.#memo = { version: this.#version, epoch, bytes: new Map() };
    const waits = (pin: { readonly since: number; readonly before: number }) =>
      open.some((id) => id >= pin.since && id < pin.before);
    // Live figures are read every time, beside the memoized resident ones.
    let live = 0;
    if (this.#liveFigures > 0)
      for (const pin of this.#pins) if (!pin.resident && waits(pin)) live += pin.bytes?.() ?? 0;
    const key = open.join();
    const known = this.#memo.bytes.get(key);
    if (known !== undefined && !VERIFY_CACHED_BYTES) return known + live;
    let bytes = 0;
    for (const pin of this.#pins) if (pin.resident && waits(pin)) bytes += pin.bytes?.() ?? 0;
    // Test builds read it again on every hit: a memo kept past a change throws.
    if (known !== undefined) verifyUnion(known, bytes);
    this.#memo.bytes.set(key, bytes);
    return bytes + live;
  }

  get heldPins(): number {
    return this.#pins.size;
  }

  /** The memory every hold returns (`blockedBytes` of all live readers: each hold waits for one). */
  heldBytes(): number {
    return this.blockedBytes(this.#live);
  }

  /** Holds whose figure is read live (`holdUntilOlderClose`'s `"live"`): while any is registered,
   * no union of these readers' pins is memoized (`ViewPinSpace`). */
  get liveFigures(): number {
    return this.#liveFigures;
  }
  #liveFigures = 0;

  /**
   * Puts `holds`, none of which waits for a live reader before `from`, with the oldest one from
   * there on that each waits for, or with those that are due.
   */
  #wait(holds: readonly Hold[], from: number): void {
    let oldest: number | undefined;
    // In the order they opened.
    for (const id of this.#live)
      if (id >= from) {
        oldest = id;
        break;
      }
    const due: Hold[] = [];
    for (const hold of holds) {
      if (oldest === undefined || oldest >= hold.before) due.push(hold);
      else {
        const waiting = this.#waiting.get(oldest);
        if (waiting === undefined) this.#waiting.set(oldest, [hold]);
        else waiting.push(hold);
      }
    }
    if (due.length > 0) this.#due = [...this.#due, ...due].sort((a, b) => b.order - a.order);
  }

  /** Runs every hold that waits for no live reader, in the order they came; returns how many. */
  #drain(): number {
    let ran = 0;
    for (;;) {
      // Asked for again after each: a release may close readers.
      const due = this.#due.pop();
      if (due === undefined) return ran;
      this.#pins.delete(due);
      this.#version++;
      if (!due.resident && due.bytes !== undefined) this.#liveFigures--;
      due.release();
      ran += 1;
    }
  }
}

/** Views' pins by identity (`ViewPinSpace`): their readers and their pinned states. */
export interface ViewPins extends PinSet {
  readonly readers: readonly number[];
  readonly states: readonly WriteState[];
}

/**
 * One write engine's pins as a governor `PinSpace`: what its readers' holds and its state pins
 * keep from release, each held object once, however many views keep it
 * (`ReaderRegistry.blockedBytes`, `Shared.blockedStateBytes`). The writer's holdings name it
 * (`LentHoldings.pins`): its readers' holds and state pins are memory the writer's accounts hold.
 */
export class ViewPinSpace implements PinSpace {
  /**
   * @param stateVersion Changes whenever `stateBytes` may answer differently for some states (a
   * state pinned or released, the current state replaced); never decreases. Without it, no union
   * is memoized.
   */
  constructor(
    readonly readers: ReaderRegistry,
    readonly stateBytes: ((states: Iterable<WriteState>) => number) | undefined,
    readonly stateVersion?: () => number,
  ) {}

  of(readers: readonly number[], states: readonly WriteState[]): ViewPins {
    return new PinsOf(this, readers, states);
  }

  /**
   * The version that a single set's union is memoized under: it changes whenever any union of
   * this space may change. Both counters only grow, so their sum changes when either does.
   */
  #version(): number | null {
    // Three counters that only grow: their sum changes when any does.
    // A hold whose figure is read live has no version.
    return this.stateVersion === undefined || this.readers.liveFigures > 0
      ? null
      : this.readers.version + this.stateVersion() + residentEpoch();
  }

  /**
   * `PinSpace.version`: changes whenever any union of this space may change: the reader
   * registry's holds and readers, which states are pinned or current, and the resident epoch,
   * which every resident figure a hold or a state reports moves (write/resident-epoch.ts; without
   * it the knot ledger would keep a union a grown hold had changed, and a knot would go unrefused).
   * NaN (never equal, so nothing keyed on it is reused) while a hold's figure is read live
   * (`ReaderRegistry.liveFigures`), or without a state version while states are counted.
   */
  version(): number {
    if (this.readers.liveFigures > 0) return NaN;
    if (this.stateVersion !== undefined)
      return this.readers.version + this.stateVersion() + residentEpoch();
    return this.stateBytes === undefined ? this.readers.version + residentEpoch() : NaN;
  }

  /** Several sets of this space as one (a statement's views); sets of another space are left out. */
  join(sets: Iterable<PinSet | undefined>): ViewPins {
    const readers: number[] = [];
    const states: WriteState[] = [];
    for (const set of sets) {
      if (set?.space !== this) continue;
      const pins = set as ViewPins;
      for (const reader of pins.readers) readers.push(reader);
      for (const state of pins.states) states.push(state);
    }
    return this.of(readers, states);
  }

  union(sets: readonly PinSet[]): number {
    const one = sets.length === 1 ? sets[0] : undefined;
    // One set of this space (a waiting statement's, read on every drain pass): memoized under the
    // space's version (the governor re-read every waiter's pins on every pass).
    if (one instanceof PinsOf && one.space === this) {
      const version = this.#version();
      if (version !== null && one.version === version) {
        if (VERIFY_CACHED_BYTES) verifyUnion(one.bytes, this.#bytes(one));
        return one.bytes;
      }
      const bytes = this.#bytes(one);
      if (version !== null) {
        one.version = version;
        one.bytes = bytes;
      }
      return bytes;
    }
    return this.#bytes(one?.space === this ? (one as ViewPins) : this.join(sets));
  }

  #bytes(pins: ViewPins): number {
    if (pins.readers.length === 0 && pins.states.length === 0) return 0;
    return this.readers.blockedBytes(pins.readers) + (this.stateBytes?.(pins.states) ?? 0);
  }
}

/** A `ViewPins` made by `ViewPinSpace.of`, with its union memoized under the space's version. */
class PinsOf implements ViewPins {
  /** The space version `bytes` was read at (-1: none). */
  version = -1;
  bytes = 0;
  constructor(
    readonly space: ViewPinSpace,
    readonly readers: readonly number[],
    readonly states: readonly WriteState[],
  ) {}
}

/** A memoized pin figure that no longer matches what it memoizes (test builds only). */
export class StalePinFigureError extends Error {
  readonly code = "MINNOW_STALE_PIN_FIGURE";
  constructor(memoized: number, actual: number) {
    super(
      `A memoized pin figure is stale: ${String(memoized)} bytes memoized, ${String(actual)} now`,
    );
    this.name = "StalePinFigureError";
  }
}

function verifyUnion(memoized: number, actual: number): void {
  if (memoized !== actual) throw new StalePinFigureError(memoized, actual);
}

/** What snapshots and readers share: the space, caches of decoded metadata, the write path's budget. */
export interface Shared {
  readonly governor: import("../memory/governor.js").MemoryGovernor;
  /** The write engine's holder chain: growth inside a write statement is holder growth from it. */
  readonly holderChain: import("../memory/governor.js").HolderChain;
  readonly space: Space;
  /** The write path's own budget for resident metadata and short leases. */
  readonly budget: ByteBudget;
  readonly readers: ReaderRegistry;
  /** What views' pins keep, by identity (`ViewPinSpace`). */
  readonly pins: ViewPinSpace;
  /**
   * An extent-space pin on the root of `state`, shared by every view of that state (refcounted:
   * the space pin is taken once per state and released with the last view).
   */
  pinState(state: WriteState, label: string): SpacePin;
  /**
   * The memory pins of `states` keep from release, each object once: their space pins, roots,
   * group directories and chunks, whichever other pins keep them too, except what the current
   * state references (the writer's, never a reader's to return) (`Snapshot.blockedBytes`).
   */
  blockedStateBytes?(states: Iterable<WriteState>): number;
  runReader(ref: RunRef): RunReader | Promise<RunReader>;
  /**
   * A group's root through the metadata reader (format/metadata-reader.ts): cached and shared,
   * synchronous on a hit, charged to `budget` until the `Held` is released.
   */
  groupRoot(ref: BlobRef, budget: ByteBudget): MaybePromise<Held<GroupRoot>>;
  /** A group's canonical deletion words (bit set = deleted), checked against its stored row count. */
  /** `budget` pays for the read: a query's snapshot budget, sized into its read bound. */
  bitmap(ref: BlobRef, rowCount: number, budget?: ByteBudget): Uint32Array | Promise<Uint32Array>;
}
