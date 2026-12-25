/**
 * Index run merges (PROPOSAL.md "Maintenance"; access/write-path.ts "Backpressure").
 *
 * ## Levels
 * Each index's durable runs are a list, newest first (`TableView.runs`). A flush adds one run at
 * level 0 at the front. Levels never decrease from newest to oldest, so the runs of one level are
 * contiguous. A merge takes **every run of one level** and writes one sorted run at the next level,
 * placed where its inputs were: recency order is kept, so a tombstone stays in the same layer as its
 * put or a newer one (access/key-index.ts "Structure"), and resolution is unchanged.
 * - **Sorted runs.** Each run counts except the continuation pieces of a merge output: an output
 *   that outgrows one run's block index is split into pieces in ascending key order (possibly
 *   inside one key's entries), and every piece after the first carries `RunRef.continues`.
 *   Together they are one sorted run.
 * - **Debt.** A level holding `fanIn` sorted runs (8) is debt. Merges run only while some level is
 *   in debt, lowest level first, and stop when none is. So each entry is rewritten once per level it
 *   climbs: write amplification is 1 + ⌈log₈(entries / memtable entries)⌉ (2 at 1M keyed rows, 3 at
 *   5M), and a point read meets at most 7 overlapping runs per level.
 * - **Bottom.** A merge whose inputs reach the oldest run drops the tombstones left (no older put
 *   can exist); a put and its tombstone that meet cancel at any level (runs.ts "Writing").
 *
 * ## A merge
 * - Streams: each input is read a batch of blocks at a time through the extent space (a lease
 *   charged to the merge's grant), entries go through a heap of the inputs' current entries into a
 *   `RunEncoder`, and the encoder's parts are appended to an `ExtentBuilder` 256 KiB at a time. The
 *   output's block index and fences (≤ 1 MiB each) are the only parts held whole; past
 *   `splitBytes` the output is split before the next entry (never between a put and its own
 *   tombstone), so fences stay bounded even when one key has many row ids.
 * - A merge that fails before its publish (a run it cannot encode, a read the budget refuses)
 *   never fails the write path (engine.ts): its writer is aborted, the inputs stay, the failure is
 *   counted, and it is retried once with a quarter of the split bound before the inputs are left
 *   alone until they change.
 * - Charges reusable working memory to a private grant admitted before it starts. Completed
 *   pieces move their boundary-key and descriptor ownership to the publication account before
 *   the old charge is returned. That account grows with piece count; temporary pressure unwinds
 *   the provisional writer/leases/output before the owner's cancellable metadata retry waits.
 * - Yields to the event loop (a task, not a microtask) when the shared worker clock is due
 *   (exec/pipeline.ts, ruling R23.5), and stops at a slice boundary when the write path closes.
 *   Its scratch is owned by the merge (never module-level), so two merges could interleave.
 * - Publishes by root swap under the write path's publish lock (engine.ts), retiring its inputs'
 *   extents; the extent space's two-generation reclaim and the readers' pins keep older views'
 *   runs readable. A crash before the publish leaves orphans the next open frees.
 */
import { ownedController } from "../signals.js";
import type { ExtentRef, RunRef } from "../format/manifest.js";
import { requireBits, RUN_CODEC } from "../durable-format.js";
import { StoreCorruptionError } from "../storage/contract.js";
import { OBJECT_OVERHEAD_BYTES } from "../memory/governor.js";
import type { ByteBudget, SpaceReader } from "../access/space.js";
import type { ExtentBuilder, ExtentWriter, ReadLease } from "../storage/extents.js";
import { compareBytes } from "../vector/varlen.js";
import { taskClock, yieldTask } from "../exec/pipeline.js";
import { charged, need as sharedNeed } from "./bytes.js";
import { RunRangeInput, rangeRunBytes } from "./range-input.js";
import { runKeyBytes } from "./overflow-keys.js";
import {
  BLOCK_BYTES,
  MAX_KEY_BYTES,
  RUN_BUFFER_OVERHEAD,
  RunEncoder,
  runRef,
  type RunReader,
} from "./runs.js";

// Module-local copies of imported bindings read inside per-row loops. A local binding is a
// plain constant load; an imported one is a live-binding read on every iteration, which V8 does
// not hoist out of the loop (and is a getter call under SSR-style module transforms).
const need = sharedNeed;

export { yieldTask, YIELD_INTERVAL_MS } from "../exec/pipeline.js";

/** Sorted runs per level before the level is merged. */
export const FAN_IN = 8;
/** An output run is split at the next key boundary once its block index or fences pass this. */
export const SPLIT_BYTES = 896 * 1024;
/** Encoded parts are appended to the output extent this many bytes at a time. */
const DRAIN_BYTES = 256 * 1024;
/** Blocks read per input per lease. */
const BATCH_BLOCKS = 16;
/** Working memory charged per merge before it starts: staging, the encoder's buffers, slack. */
export const MERGE_FIXED_BYTES = 4 * 1024 * 1024;
/** And per input: one batch of blocks (≤ 16 × ~4 KiB). */
export const MERGE_INPUT_BYTES = BATCH_BLOCKS * 4200;
export function mergeInputBytes(ref: RunRef): number {
  return Math.max(MERGE_INPUT_BYTES, rangeRunBytes(ref, 1));
}
export function mergeWorkingBytes(refs: readonly RunRef[]): number {
  let bytes = MERGE_FIXED_BYTES,
    longest = 2048;
  for (const ref of refs) {
    bytes += mergeInputBytes(ref);
    longest = Math.max(longest, runKeyBytes(ref));
  }
  return bytes + (longest > 2048 ? 8 * longest : 0);
}

/** `mergeWorkingBytes` of `mergeSortedRuns`: each list is one sorted run, one piece open at a time. */
export function sortedMergeWorkingBytes(lists: ReadonlyArray<readonly RunRef[]>): number {
  let inputs = 0,
    longest = 2048;
  for (const pieces of lists) {
    let most = 0;
    for (const ref of pieces) {
      most = Math.max(most, mergeInputBytes(ref));
      longest = Math.max(longest, runKeyBytes(ref));
    }
    inputs += most;
  }
  return MERGE_FIXED_BYTES + inputs + (longest > 2048 ? 8 * longest : 0);
}

export interface MergePolicy {
  readonly fanIn: number;
  readonly splitBytes: number;
  /** Tests: also split an output run past this many entries (small data reaches splits). */
  readonly splitEntries: number | null;
  /** Tests: yield after this many entries instead of by time (deterministic crash sweeps). */
  readonly sliceEntries: number | null;
}

export const DEFAULT_MERGE_POLICY: MergePolicy = {
  fanIn: FAN_IN,
  splitBytes: SPLIT_BYTES,
  splitEntries: null,
  sliceEntries: null,
};

/**
 * Sorted runs among `runs[from, to)`, all of one level (see "Levels"): every run but the
 * continuation pieces of a merge output (`RunRef.continues`, review B3-p2b-2 B4). Equal endpoints
 * prove nothing: independent merges of one popular key all have minKey = maxKey.
 */
export function sortedRuns(runs: readonly RunRef[], from: number, to: number): number {
  let count = 0;
  for (let k = from; k < to; k++) if (need(runs[k]).continues !== true) count += 1;
  return count;
}

/**
 * Where `compact()`'s next merge starts in one index's runs (newest first); it ends at the oldest.
 * Whole sorted runs, at least two of them when there are, and more while they are within `pieces`
 * runs. A merge that starts inside a sorted run leaves that run's first pieces beside its output, so
 * an index of more than `pieces` pieces would never become one sorted run.
 */
export function compactFrom(runs: readonly RunRef[], pieces: number): number {
  let from = runs.length,
    sorted = 0;
  for (let k = runs.length - 1; k >= 0; k--) {
    if (need(runs[k]).continues === true) continue;
    if (sorted >= 2 && runs.length - k > pieces) break;
    from = k;
    sorted += 1;
  }
  return from;
}

export interface MergePlan {
  /** Inputs: `runs[from, to)`, every run of `level`. */
  readonly from: number;
  readonly to: number;
  readonly level: number;
  /** The inputs reach the oldest run: tombstones are dropped. */
  readonly bottom: boolean;
}

/** The lowest level in debt, or null (runs newest first; levels never decrease). */
export function planMerge(runs: readonly RunRef[], fanIn: number): MergePlan | null {
  let from = 0;
  while (from < runs.length) {
    const level = need(runs[from]).level;
    let to = from + 1;
    while (to < runs.length && need(runs[to]).level === level) to += 1;
    if (sortedRuns(runs, from, to) >= fanIn) return { from, to, level, bottom: to === runs.length };
    from = to;
  }
  return null;
}

/** Level-0 runs of a list (backpressure and stats): sorted runs, a run's continuation pieces
 * (a flush splits a run of wide keys) counted with it, as `sortedRuns` counts them. */
export function levelZero(runs: readonly RunRef[]): number {
  let count = 0;
  for (let at = 0; at < runs.length && need(runs[at]).level === 0; at++)
    if (need(runs[at]).continues !== true) count += 1;
  return count;
}

/** A run's extent: its entries, fences and Bloom directory share it (runs.ts "Stored form"). */
export function runExtent(run: RunRef): ExtentRef {
  return run.entries.extent;
}

interface MergeHead {
  readonly order: number;
  readonly bytes: Uint8Array;
  readonly keyStart: number;
  readonly keyEnd: number;
  readonly rowId: number;
  readonly tombstone: boolean;
  load(): Promise<boolean>;
  advance(): boolean;
  release(): void;
}
/** No borrowed leases survive a head load, including for inline inputs of a mixed merge. */
class OwnedCursor implements MergeHead {
  readonly #input: RunRangeInput;
  readonly #bytes: number;
  #closed = false;
  constructor(
    ref: RunRef,
    readonly order: number,
    space: SpaceReader,
    readonly budget: ByteBudget,
    signal: AbortSignal,
  ) {
    this.#bytes = rangeRunBytes(ref, 1);
    charged(budget, this.#bytes);
    try {
      this.#input = new RunRangeInput(
        space,
        budget,
        ref,
        { lower: null, upper: null },
        1,
        Infinity,
        signal,
      );
    } catch (error) {
      budget.free(this.#bytes);
      throw error;
    }
  }
  #opened = false;
  #pendingLoad: Promise<boolean> | null = null;
  #exhausted = false;
  async load(): Promise<boolean> {
    if (this.#pendingLoad !== null) {
      const pending = this.#pendingLoad;
      this.#pendingLoad = null;
      return await pending;
    }
    if (this.#exhausted) return false;
    if (!this.#opened) {
      await this.#input.open();
      this.#input.pending = false;
      this.#opened = true;
    }
    return await this.#input.advance();
  }
  advance(): boolean {
    if (!this.#opened || this.#exhausted) return false;
    const next = this.#input.advance();
    if (next === true) return true;
    if (next === false) {
      this.#exhausted = true;
      return false;
    }
    this.#pendingLoad = next;
    return false;
  }
  get bytes(): Uint8Array {
    return this.#input.bytes();
  }
  get keyStart(): number {
    return this.#input.keyStart();
  }
  get keyEnd(): number {
    return this.#input.keyEnd();
  }
  get rowId(): number {
    return this.#input.rowId;
  }
  get tombstone(): boolean {
    return this.#input.tombstone;
  }
  release(): void {
    if (this.#closed) return;
    this.#closed = true;
    const pending = this.#pendingLoad;
    this.#pendingLoad = null;
    pending?.catch(() => undefined);
    this.#input.close();
    this.budget.free(this.#bytes);
  }
}

/** One input: its blocks read a batch at a time; its current entry. */
class Cursor {
  readonly #refs: ReturnType<RunReader["blockRefs"]>;
  #next = 0;
  #lease: ReadLease | null = null;
  #blocks: readonly Uint8Array[] = [];
  #block = 0;
  #view: DataView | null = null;
  #count = 0;
  #entry = 0;
  bytes: Uint8Array = new Uint8Array(0);
  keyStart = 0;
  keyEnd = 0;
  rowId = 0;
  tombstone = false;
  done = false;

  constructor(
    reader: RunReader,
    readonly order: number,
    readonly space: SpaceReader,
    readonly budget: ByteBudget,
  ) {
    this.#refs = reader.blockRefs();
  }

  /** Loads the next batch and positions on its first entry; false at the end. */
  async load(): Promise<boolean> {
    this.release();
    if (this.#next >= this.#refs.length) {
      this.done = true;
      return false;
    }
    const refs = this.#refs.slice(this.#next, this.#next + BATCH_BLOCKS);
    this.#next += refs.length;
    this.#lease = await this.space.read(refs, { budget: this.budget });
    this.#blocks = this.#lease.bytes;
    this.#block = -1;
    return this.#nextBlock() || this.load();
  }

  #nextBlock(): boolean {
    this.#block += 1;
    const bytes = this.#blocks[this.#block];
    if (bytes === undefined) return false;
    if (bytes.length < 2) throw new StoreCorruptionError("Run block is truncated");
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const count = view.getUint16(0, true);
    if (count < 1 || 2 + 2 * count > bytes.length || bytes.length > BLOCK_BYTES + 2)
      throw new StoreCorruptionError("Run block offsets are invalid");
    this.#end = 2 + 2 * count;
    this.bytes = bytes;
    this.#view = view;
    this.#count = count;
    this.#entry = 0;
    this.#decode();
    return true;
  }

  #end = 0;
  #decode(): void {
    const bytes = this.bytes;
    const view = need(this.#view);
    let at = view.getUint16(2 + this.#entry * 2, true);
    // Same grammar as runs.ts validateBlock, checked while decoding instead of assuming a
    // checksummed block is structurally valid. No second pass, temporary entry or allocation.
    if (at !== this.#end || at >= bytes.length)
      throw new StoreCorruptionError("Run block entries do not tile its bytes");
    const first = bytes[at++] ?? 0;
    let length = first;
    if (first >= 128) {
      if (at >= bytes.length) throw new StoreCorruptionError("Run key length is truncated");
      const second = bytes[at++] ?? 0;
      if (second === 0 || second >= 128)
        throw new StoreCorruptionError("Run key length is not canonical");
      length = (first & 127) + second * 128;
    }
    const end = at + length + 7;
    if (length > MAX_KEY_BYTES || end > bytes.length)
      throw new StoreCorruptionError("Run block entry is truncated or too wide");
    if (this.#entry === this.#count - 1 && end !== bytes.length)
      throw new StoreCorruptionError("Run block has trailing bytes");
    const flags = bytes[end - 1] ?? 0;
    requireBits(flags, RUN_CODEC.flags, "run entry flags", StoreCorruptionError);
    this.#end = end;
    this.keyStart = at;
    this.keyEnd = at + length;
    this.rowId =
      view.getUint32(at + length, true) + view.getUint16(at + length + 4, true) * 2 ** 32;
    this.tombstone = (flags & 1) === 1;
  }

  /** Moves to the next entry: true when one is ready, false when the batch is used up. */
  advance(): boolean {
    this.#entry += 1;
    if (this.#entry < this.#count) {
      this.#decode();
      return true;
    }
    return this.#nextBlock();
  }

  release(): void {
    this.#lease?.release();
    this.#lease = null;
    this.#blocks = [];
  }
}

/** Orders cursors by (key, row id, input order): the merge's heap. */
function less(a: MergeHead, b: MergeHead): boolean {
  const order = compareBytes(a.bytes, a.keyStart, a.keyEnd, b.bytes, b.keyStart, b.keyEnd);
  if (order !== 0) return order < 0;
  if (a.rowId !== b.rowId) return a.rowId < b.rowId;
  return a.order < b.order;
}

class Heap {
  readonly items: MergeHead[] = [];

  push(cursor: MergeHead): void {
    const items = this.items;
    items.push(cursor);
    let k = items.length - 1;
    while (k > 0) {
      const parent = (k - 1) >>> 1;
      if (!less(need(items[k]), need(items[parent]))) break;
      [items[k], items[parent]] = [need(items[parent]), need(items[k])];
      k = parent;
    }
  }

  /** Restores the order after the top changed. */
  down(): void {
    const items = this.items;
    let k = 0;
    for (;;) {
      const left = 2 * k + 1;
      if (left >= items.length) return;
      const right = left + 1;
      const child =
        right < items.length && less(need(items[right]), need(items[left])) ? right : left;
      if (!less(need(items[child]), need(items[k]))) return;
      [items[k], items[child]] = [need(items[child]), need(items[k])];
      k = child;
    }
  }

  pop(): void {
    const items = this.items;
    const last = need(items.pop());
    if (items.length === 0) return;
    items[0] = last;
    this.down();
  }
}

export class MergeAbortedError extends Error {
  constructor() {
    super("The merge stopped: the write path is closing");
    this.name = "MergeAbortedError";
  }
}

export interface MergeInput {
  readonly space: SpaceReader;
  readonly writer: ExtentWriter;
  /** The merge's own grant: leases and staging (`MERGE_FIXED_BYTES` + inputs). */
  readonly grant: ByteBudget;
  /** Publication ownership, growing with piece count. The owner must unwind/retry on pressure
   * before waiting; live keys never wait inside the fixed working account. */
  readonly outputBudget: ByteBudget;
  /** Input readers, newest first. */
  readonly readers: readonly RunReader[];
  /** The output level. */
  readonly level: number;
  readonly bottom: boolean;
  readonly policy: MergePolicy;
  /** True when the merge must stop (checked at every slice boundary). */
  readonly stopped: () => boolean;
  /** Cancels outstanding overflow payload/directory I/O when the owner closes. */
  readonly signal?: AbortSignal;
}

export interface MergeOutput {
  /** Boundary-key ownership remains charged until publication or abort. */
  release(): void;
  /** The output runs in ascending key order (none when everything cancelled). */
  readonly runs: readonly RunRef[];
  readonly entriesIn: number;
  readonly entriesOut: number;
  readonly cancelled: number;
  readonly bytesWritten: number;
  /** Task yields taken (R23 slices). */
  readonly slices: number;
}

/** The same encoder/heap owns every output; ordinary resident-reader callers keep their path. */
export async function mergeRuns(input: MergeInput): Promise<MergeOutput> {
  let estimate = 0;
  for (const reader of input.readers) estimate += runExtent(reader.ref).length;
  const overflow = input.readers.some((reader) => (reader.ref.encoding ?? 1) === 2);
  return mergeHeads(input, input.readers.length, estimate, overflow, (k, signal) => {
    const reader = need(input.readers[k]);
    return overflow
      ? new OwnedCursor(reader.ref, k, input.space, input.grant, signal)
      : new Cursor(reader, k, input.space, input.grant);
  });
}
export interface SortedMergeInput extends Omit<MergeInput, "readers"> {
  /** Each list is ONE sorted run, continuation pieces in order; borrowed until settlement. */
  readonly runs: ReadonlyArray<readonly RunRef[]>;
}
/** `runs` (one index's, newest first) as `mergeSortedRuns` takes them: a list per sorted run. */
export function sortedRunLists(runs: readonly RunRef[]): RunRef[][] {
  const lists: RunRef[][] = [];
  for (const run of runs) {
    const last = lists[lists.length - 1];
    if (run.continues === true && last !== undefined) last.push(run);
    else if (run.continues === true) {
      // A merge that starts inside a sorted run: its first piece here begins the list.
      const { continues: _continues, ...first } = run;
      void _continues;
      lists.push([first]);
    } else lists.push([run]);
  }
  return lists;
}
/** Bounded directory/block work: one current piece per logical input, never resident indexes. */
class PieceCursor implements MergeHead {
  #next = 0;
  #current: OwnedCursor | null = null;
  constructor(
    readonly pieces: readonly RunRef[],
    readonly order: number,
    readonly space: SpaceReader,
    readonly budget: ByteBudget,
    readonly signal: AbortSignal,
  ) {}
  async load(): Promise<boolean> {
    for (;;) {
      this.signal.throwIfAborted();
      if (this.#current !== null) {
        if (await this.#current.load()) {
          this.signal.throwIfAborted();
          return true;
        }
        this.#current.release();
        this.#current = null;
      }
      const ref = this.pieces[this.#next++];
      if (ref === undefined) return false;
      this.#current = new OwnedCursor(ref, this.order, this.space, this.budget, this.signal);
    }
  }
  advance(): boolean {
    return this.#current !== null && this.#current.advance();
  }
  get bytes(): Uint8Array {
    return need(this.#current).bytes;
  }
  get keyStart(): number {
    return need(this.#current).keyStart;
  }
  get keyEnd(): number {
    return need(this.#current).keyEnd;
  }
  get rowId(): number {
    return need(this.#current).rowId;
  }
  get tombstone(): boolean {
    return need(this.#current).tombstone;
  }
  release(): void {
    this.#current?.release();
    this.#current = null;
  }
}
export async function mergeSortedRuns(input: SortedMergeInput): Promise<MergeOutput> {
  const control = 1024 + input.runs.length * 256;
  charged(input.grant, control);
  try {
    let estimate = 0,
      overflow = false;
    for (const pieces of input.runs)
      for (const [i, ref] of pieces.entries()) {
        if ((i === 0 && ref.continues === true) || (i > 0 && ref.continues !== true))
          throw new TypeError("Sorted merge input must be one continuation run");
        estimate += runExtent(ref).length;
        overflow ||= (ref.encoding ?? 1) === 2;
      }
    const output = await mergeHeads(
      input,
      input.runs.length,
      estimate,
      overflow,
      (k, signal) => new PieceCursor(need(input.runs[k]), k, input.space, input.grant, signal),
    );
    try {
      input.signal?.throwIfAborted();
      if (input.stopped()) throw new MergeAbortedError();
      return output;
    } catch (error) {
      output.release();
      throw error;
    }
  } finally {
    input.grant.free(control);
  }
}
/**
 * Whether no two of `lists` (each one sorted run, in key order) can hold a common key: their key
 * ranges do not meet. It says nothing of a key one list holds twice. False for keys stored out of line, whose bounds may be prefixes.
 */
export function runsDisjoint(lists: ReadonlyArray<readonly RunRef[]>): boolean {
  const ranges: Array<{ readonly min: Uint8Array; readonly max: Uint8Array }> = [];
  for (const pieces of lists) {
    const first = pieces[0],
      last = pieces[pieces.length - 1];
    if (first === undefined || last === undefined) continue;
    if (pieces.some((run) => (run.encoding ?? 1) !== 1)) return lists.length < 2;
    ranges.push({ min: first.minKey, max: last.maxKey });
  }
  const order = (a: Uint8Array, b: Uint8Array) => compareBytes(a, 0, a.length, b, 0, b.length);
  ranges.sort((a, b) => order(a.min, b.min));
  return ranges.every((range, k) => k === 0 || order(need(ranges[k - 1]).max, range.min) < 0);
}

/**
 * `runs` (each list is one sorted run) read as one, in (key, row id) order, holding one entry a
 * run. `advance` moves to the first entry too; `head` is the current one until the next call.
 */
export class SortedRuns {
  readonly #cursors: PieceCursor[] = [];
  readonly #heap = new Heap();
  #opened = false;
  constructor(
    readonly input: {
      readonly space: SpaceReader;
      readonly budget: ByteBudget;
      readonly runs: ReadonlyArray<readonly RunRef[]>;
      readonly signal: AbortSignal;
    },
  ) {}
  get head(): Pick<MergeHead, "bytes" | "keyStart" | "keyEnd" | "rowId"> {
    return need(this.#heap.items[0]);
  }
  /** False at the end. */
  advance(): boolean | Promise<boolean> {
    const top = this.#heap.items[0];
    if (!this.#opened) return this.#open();
    if (top === undefined) return false;
    if (!top.advance()) return this.#load(top);
    this.#heap.down();
    return true;
  }
  async #open(): Promise<boolean> {
    this.#opened = true;
    const { runs, space, budget, signal } = this.input;
    for (const [k, pieces] of runs.entries()) {
      signal.throwIfAborted();
      const cursor = new PieceCursor(pieces, k, space, budget, signal);
      this.#cursors.push(cursor);
      if (await cursor.load()) this.#heap.push(cursor);
    }
    return this.#heap.items.length > 0;
  }
  async #load(top: MergeHead): Promise<boolean> {
    this.#heap.pop();
    if (await top.load()) this.#heap.push(top);
    return this.#heap.items.length > 0;
  }
  close(): void {
    for (const cursor of this.#cursors) cursor.release();
  }
}

/**
 * The lowest key two entries of `runs` hold (each list is one sorted run), or null: one ordered
 * pass holding one entry a run. The runs hold no tombstones (an index build's).
 */
export async function repeatedKey(input: {
  readonly space: SpaceReader;
  readonly budget: ByteBudget;
  readonly runs: ReadonlyArray<readonly RunRef[]>;
  /** Called at each slice; it throws to stop the pass. */
  readonly check: () => void;
  readonly signal: AbortSignal;
}): Promise<Uint8Array | null> {
  const { signal } = input;
  const entries = new SortedRuns(input);
  let last: Uint8Array = new Uint8Array(0),
    length = -1,
    held = 0;
  try {
    for (let read = 1; ; read++) {
      const next = entries.advance();
      if (!(next instanceof Promise ? await next : next)) return null;
      const { bytes, keyStart, keyEnd } = entries.head;
      if (length >= 0 && compareBytes(last, 0, length, bytes, keyStart, keyEnd) === 0)
        return last.slice(0, length);
      length = keyEnd - keyStart;
      if (length > last.length) {
        const capacity = Math.max(256, 2 * length);
        charged(input.budget, capacity);
        input.budget.free(held);
        held = capacity;
        last = new Uint8Array(capacity);
      }
      last.set(bytes.subarray(keyStart, keyEnd));
      if ((read & 255) === 0) {
        input.check();
        signal.throwIfAborted();
        if (taskClock.due()) await yieldTask();
      }
    }
  } finally {
    entries.close();
    input.budget.free(held);
  }
}
async function mergeHeads(
  input: Omit<MergeInput, "readers">,
  count: number,
  estimate: number,
  overflow: boolean,
  make: (k: number, signal: AbortSignal) => MergeHead,
): Promise<MergeOutput> {
  const { writer, grant, policy, outputBudget } = input;
  const signal = input.signal ?? ownedController().signal;
  const cursors: MergeHead[] = [];
  const heap = new Heap();
  const runs: RunRef[] = [];
  let outputCharge = 0;
  const release = () => {
    const bytes = outputCharge;
    outputCharge = 0;
    if (bytes > 0) outputBudget.free(bytes);
  };
  let complete = false;
  let builder: ExtentBuilder | null = null;
  let queue: Uint8Array[] = [];
  let queued = 0;
  let written = 0;
  let entriesIn = 0;
  let entriesOut = 0;
  let cancelled = 0;
  let slices = 0;
  const open = (): ExtentBuilder => writer.open(Math.max(64 * 1024, estimate - written + 4096));
  const checkMerge = () => {
    if (input.stopped()) throw new MergeAbortedError();
  };
  let encoder = new RunEncoder(
    (part) => {
      queue.push(part);
      queued += part.length;
    },
    input.bottom,
    false,
    grant,
    overflow ? 2 : 1,
    true,
  );
  const drain = async (): Promise<void> => {
    if (queue.length === 0) return;
    const target = (builder ??= open());
    const need = target.length + queued - target.capacity;
    if (need > 0) target.extend(Math.max(need, 256 * 1024));
    const parts = queue;
    queue = [];
    written += queued;
    queued = 0;
    await target.append(parts);
    for (const part of parts) encoder.releasePart(part);
  };
  const finishRun = async (): Promise<void> => {
    const summary = await encoder.finishAsync(checkMerge);
    try {
      cancelled += encoder.cancelled;
      encoder.close();
      await drain();
      const target = builder;
      builder = null;
      if (target === null) return;
      const sealed = await target.seal();
      if (summary === null || sealed === null) return;
      // Keys are exact native copies. Fund their existing backing and retained descriptors
      // before constructing the RunRef or refunding the encoder's old ownership. The
      // publication account grows normally, or throws to the outer unwind/retry boundary.
      const bytes =
        summary.minKey.buffer.byteLength +
        summary.maxKey.buffer.byteLength +
        2 * RUN_BUFFER_OVERHEAD +
        6 * OBJECT_OVERHEAD_BYTES +
        (summary.keyStorage === undefined
          ? 0
          : summary.keyStorage.minimum.buffer.byteLength +
            summary.keyStorage.maximum.buffer.byteLength +
            2 * RUN_BUFFER_OVERHEAD +
            OBJECT_OVERHEAD_BYTES);
      charged(outputBudget, bytes);
      outputCharge += bytes;
      const blobs = sealed.blobs;
      entriesOut += summary.entryCount;
      const piece = runRef(summary, blobs, input.level);
      // Every piece after the first continues this output's sorted run.
      runs.push(runs.length === 0 ? piece : { ...piece, continues: true });
    } finally {
      // Appended payload is consumed; retained keys are now paid by publication, or the
      // attempted piece is abandoned. No per-encoder release closure is retained.
      summary?.release();
    }
  };
  try {
    for (let k = 0; k < count; k++) {
      if (k > 0 && policy.sliceEntries === null && taskClock.due()) {
        await yieldTask();
        slices += 1;
        if (input.stopped()) throw new MergeAbortedError();
      }
      signal.throwIfAborted();
      const cursor = make(k, signal);
      cursors.push(cursor);
      if (await cursor.load()) heap.push(cursor);
    }
    let sinceCheck = 0;
    while (heap.items.length > 0) {
      const top = need(heap.items[0]);
      const full =
        encoder.indexBytes > policy.splitBytes ||
        (policy.splitEntries !== null && encoder.entryCount >= policy.splitEntries);
      if (full && encoder.canEndBefore(top.bytes, top.keyStart, top.keyEnd, top.rowId)) {
        await finishRun();
        encoder = new RunEncoder(
          (part) => {
            queue.push(part);
            queued += part.length;
          },
          input.bottom,
          false,
          grant,
          overflow ? 2 : 1,
          true,
        );
        if (policy.sliceEntries === null && taskClock.due()) {
          await yieldTask();
          slices += 1;
          if (input.stopped()) throw new MergeAbortedError();
          sinceCheck = 0;
        }
      }
      encoder.add(top.bytes, top.keyStart, top.keyEnd, top.rowId, top.tombstone);
      if (encoder.hasPendingBloom) {
        await encoder.drainBloom(checkMerge);
        slices += 1;
      }
      entriesIn += 1;
      let reloaded = false;
      if (top.advance()) heap.down();
      else {
        heap.pop();
        reloaded = true;
        if (await top.load()) heap.push(top);
      }
      if (queued >= DRAIN_BYTES) await drain();
      sinceCheck += 1;
      const due =
        policy.sliceEntries === null
          ? (reloaded || sinceCheck >= 256) && taskClock.due()
          : sinceCheck >= policy.sliceEntries;
      if (due) {
        await yieldTask();
        slices += 1;
        if (input.stopped()) throw new MergeAbortedError();
        sinceCheck = 0;
      } else if (sinceCheck >= 256 && policy.sliceEntries === null) sinceCheck = 0;
    }
    await finishRun();
    complete = true;
  } finally {
    encoder.close();
    if (!complete) release();
    for (const cursor of cursors) cursor.release();
  }
  return { runs, entriesIn, entriesOut, cancelled, bytesWritten: written, slices, release };
}
