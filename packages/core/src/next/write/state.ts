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

/**
 * Deletions of rows in durable groups: group id → position → seq. One instance per table for the
 * write path's life, shared by every view: a view reads the entries with
 * `foldedThrough < seq ≤ bound` (older ones are in its root's bitmaps), so a publish that folds
 * entries into bitmaps never changes what an older view sees.
 */
export class GroupDeletes {
  readonly byGroup = new Map<number, Map<number, number>>();

  add(groupId: number, position: number, seq: number): void {
    let positions = this.byGroup.get(groupId);
    if (positions === undefined) {
      positions = new Map();
      this.byGroup.set(groupId, positions);
    }
    positions.set(position, seq);
  }

  remove(groupId: number, position: number): void {
    this.byGroup.get(groupId)?.delete(position);
  }

  restamp(groupId: number, position: number, seq: number): void {
    const positions = this.byGroup.get(groupId);
    if (positions?.has(position) === true) positions.set(position, seq);
  }

  /** Positions of `groupId` deleted with `after < seq ≤ bound`. */
  between(groupId: number, after: number, bound: number): number[] {
    const out: number[] = [];
    for (const [position, seq] of this.byGroup.get(groupId) ?? [])
      if (seq > after && seq <= bound) out.push(position);
    return out;
  }

  /** Forgets positions deleted with seq ≤ `through` (folded into bitmaps every reader uses). */
  prune(through: number): void {
    for (const [groupId, positions] of this.byGroup) {
      for (const [position, seq] of positions) if (seq <= through) positions.delete(position);
      if (positions.size === 0) this.byGroup.delete(groupId);
    }
  }

  get size(): number {
    let size = 0;
    for (const positions of this.byGroup.values()) size += positions.size;
    return size;
  }
}

export interface TableView {
  readonly tableId: number;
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
}

/** Positions of a group deleted with `after < seq ≤ bound`, from both delta sources. */
export function groupDeletions(view: TableView, groupId: number, bound: number): number[] {
  const out = view.groupDeletes.between(groupId, view.foldedThrough, bound);
  const source = view.groupSources.get(groupId);
  if (source !== undefined)
    for (const [position, seq] of source.deletions)
      if (seq > view.foldedThrough && seq <= bound) out.push(position);
  return out;
}

export interface WriteState {
  readonly root: ManifestRoot;
  readonly tables: ReadonlyMap<number, TableView>;
}

/** Live readers, in pin order, so publication pins are released once older readers are gone. */
export class ReaderRegistry {
  #next = 1;
  readonly #live = new Set<number>();
  /** Re-point holds (a pin and retained deltas), each waiting for every reader older than `before`,
   * with the bytes of memory its release returns (where known). */
  readonly #pins: Array<{
    readonly before: number;
    readonly release: () => void;
    readonly bytes: (() => number) | undefined;
  }> = [];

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

  open(): number {
    const id = this.#next++;
    this.#live.add(id);
    this.changed?.();
    return id;
  }

  close(id: number): void {
    if (!this.#live.delete(id)) return;
    const released = this.#drain();
    this.changed?.();
    // Only a close that released a hold changes what live readers keep from release.
    if (released > 0) this.released?.();
  }

  get count(): number {
    return this.#live.size;
  }

  /** Runs `release` once every reader opened before now is closed (at once if there is none).
   * `bytes` is the memory that release returns, as it stands (`blockedBytes`). */
  holdUntilOlderClose(release: () => void, bytes?: () => number): void {
    this.#pins.push({ before: this.#next, release, bytes });
    this.#drain();
    // Kept: what live readers block grew, so a waiting request's bound changed (it may now be
    // refused, or another request served); wake the owner as any change of holdings does.
    if (this.#pins.length > 0) {
      this.changed?.();
      this.released?.();
    }
  }

  /**
   * The memory the live readers `ids` keep from release: every hold registered after the oldest
   * of them opened, whichever other readers keep it too (a hold returns only once every reader
   * older than it closes, so none of it returns while any of `ids` stays open). Each hold once.
   */
  blockedBytes(ids: Iterable<number>): number {
    let oldest = Infinity;
    for (const id of ids) if (this.#live.has(id) && id < oldest) oldest = id;
    if (oldest === Infinity) return 0;
    let bytes = 0;
    for (const pin of this.#pins) if (pin.before > oldest) bytes += pin.bytes?.() ?? 0;
    return bytes;
  }

  get heldPins(): number {
    return this.#pins.length;
  }

  /** Runs every hold no live reader is older than; returns how many ran. */
  #drain(): number {
    let ran = 0;
    let oldest = Infinity;
    for (const id of this.#live) {
      oldest = id;
      break;
    }
    while (this.#pins.length > 0) {
      const first = this.#pins[0];
      if (first === undefined || first.before > oldest) break;
      this.#pins.shift();
      first.release();
      ran += 1;
    }
    return ran;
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
  constructor(
    readonly readers: ReaderRegistry,
    readonly stateBytes: ((states: Iterable<WriteState>) => number) | undefined,
  ) {}

  of(readers: readonly number[], states: readonly WriteState[]): ViewPins {
    return { space: this, readers, states };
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
    const pins =
      sets.length === 1 && sets[0]?.space === this ? (sets[0] as ViewPins) : this.join(sets);
    if (pins.readers.length === 0 && pins.states.length === 0) return 0;
    return this.readers.blockedBytes(pins.readers) + (this.stateBytes?.(pins.states) ?? 0);
  }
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
