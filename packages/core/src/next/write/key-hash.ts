/**
 * The memtable's key-index delta (access/key-index.ts "Structure"): equality-key bytes →
 * entries `(rowId, seq, put | tombstone)`, newest first per key. Typed arrays only: an
 * open-addressing table of key slots over xxHash32, keys in one byte arena, entries in parallel
 * arrays linked per key. A charged leaf directory maintains entry order on writes for lazy
 * ranges; its moves are bounded by the leaf size. Nothing is allocated per entry once grown.
 *
 * - `add` puts an entry at the head of its key's chain.
 * - `pop` removes the newest entry of the newest key touched, in exact reverse order of `add`
 *   (transaction rollback walks its undo log backwards).
 * - `restamp` changes an entry's seq (commit turns pending seqs into the LSN).
 * - `sorted` lists keys in byte order with their entries in row-id order (a run's input).
 */
import { MinnowError } from "../../minnow-error.js";
import type { MaybePromise } from "../access/key-index.js";
import { PENDING_BASE } from "../access/snapshot.js";
import { taskClock, yieldTask } from "../exec/pipeline.js";
import { hashKey } from "./key-hashes.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { compareBytes } from "../vector/varlen.js";
import { charged, copyRange, MemtableMemoryError, UNCHARGED, type Charge } from "./bytes.js";

import { keySortBytes, keySortScratch, sortKeySlotsInSlices } from "./key-sort.js";
import { OrderedEntries, type OrderHost } from "./ordered-entries.js";

import { OBJECT_OVERHEAD_BYTES } from "../memory-values.js";

export class KeyDeltaInvariantError extends MinnowError {
  readonly code = "MINNOW_KEY_DELTA_INVARIANT";
  override readonly sqlState = "XX000";
  constructor(message: string) {
    super(message);
    this.name = "KeyDeltaInvariantError";
  }
}

/** A delta's order once made: the `OrderedEntries` object and its fields (its key delta is its
 * host: no charge object or closures). */
const ORDER_OBJECT_BYTES = 2 * OBJECT_OVERHEAD_BYTES;

/** `KeyDelta.orderBytes` of a delta with no entries yet (a memtable a step opens). */
export function freshOrderBytes(entries: number): number {
  if (entries <= 0) return 0;
  return (
    ORDER_OBJECT_BYTES + EMPTY_ORDER.growthBytes(Math.min(entries, Math.ceil(entries / 32)) + 1)
  );
}

/** An order with nothing in it, for sizing a delta's first entries (`KeyDelta.orderBytes`). */
const EMPTY_ORDER = OrderedEntries.over(
  {
    allocate: () => false,
    free: () => undefined,
  },
  () => 0,
);

export type DeltaVisitor = ((
  arena: Uint8Array,
  start: number,
  end: number,
  rowId: number,
  tombstone: boolean,
  hash: number,
  bloomHash: number,
  single: boolean,
) => void) & {
  /** Bounded output drain; input ownership remains retained through its settlement. */
  flush?: () => MaybePromise<void>;
  /** True when the visitor has deferred sliceable work (e.g. a closed Bloom partition) to drain now. */
  needsDrain?: () => boolean;
  singles?: (
    data: SingleEntries,
    from: number,
    to: number,
    bound: number,
    keep: KeepEntry | null,
  ) => number;
};

/** Borrowed immutable arrays; the traversal and encodeDelta retain the delta's ownership. */
export interface SingleEntries {
  readonly arena: Uint8Array;
  readonly starts: Int32Array;
  readonly ends: Int32Array;
  readonly heads: Int32Array;
  readonly next: Int32Array;
  readonly seqs: Float64Array;
  readonly rowIds: Float64Array;
  readonly tombstones: Uint8Array;
  readonly hashes: Int32Array;
  readonly bloomHashes: Int32Array;
  readonly order: Int32Array | null;
}
type KeepEntry = (rowId: number, tombstone: boolean) => boolean;

/**
 * A typed array's headers in V8 beyond its elements: the view, its ArrayBuffer and the backing
 * store's record (about 220 bytes measured; ArenaPool charges the same 256 per buffer and view).
 */
const ARRAY_HEADER_BYTES = 256;
/**
 * The objects of a delta beyond its arrays' elements: the twelve arrays' headers and the delta.
 * An empty delta charges 1,232 bytes of elements and holds 4,080 live. A delta made with
 * `objects` charges them too: replay's staged memtables do (replaying a large
 * transaction's 1,000 staged groups, 13 key deltas each, held about 39 MB no account charged).
 * Live memtables do not yet: charged there, a live UPDATE's row read at 64 MiB is refused
 * untyped (testing/writer-holder-growth.test.ts), a live-path admission gap of its own.
 */
export const KEY_DELTA_OBJECT_BYTES = 12 * ARRAY_HEADER_BYTES + 4 * OBJECT_OVERHEAD_BYTES;
/**
 * Bytes of a fresh delta's arrays (slots 64×4, 5 key arrays 16×4, arena 256, entries
 * 16×(8+8+1+4+4)). Resizes replace arrays one for one, so headers are charged once.
 */
const INITIAL_BYTES = 64 * 4 + 5 * 16 * 4 + 256 + 16 * 25;
/** What a new key delta charges before its first key (`KeyDelta` constructor). */
export const KEY_DELTA_INITIAL_BYTES = INITIAL_BYTES;
const ENTRY_BYTES = 25;
const NO_ENTRIES = new Int32Array(0);
/** The entries `KeyDelta.addBatch` places in order at once: a power of two. */
const BATCH_ENTRIES = 2048;
/** Its slice's sort keys and order: one slice's worth for the worker, used and done within one
 * synchronous call, whatever the size of any delta. */
const SLICE_KEYS = new Float64Array(BATCH_ENTRIES);
const SLICE_ORDER = new Int32Array(BATCH_ENTRIES);

/**
 * The most a delta charges at once beyond its current arrays while it takes `keys` new keys,
 * `entries` new entries and `keyBytes` key bytes. Each array grows by doubling (key arrays,
 * slots, entry arrays, key arena), and a resize charges its new arrays before it frees the old
 * ones. When several resize in one step, the peak is at most every array's growth to its final
 * size plus the replaced arrays of one resize, at most half its final size: the largest of
 * those halves is added. `out`, when given, gets that half (`overlap`): deltas that grow one
 * after another (replay's `#putEntries`) peak at their growths plus the largest one half.
 */
function deltaAppendBytes(
  // The delta's array sizes: its keys and key arrays' capacity, hash slots, entries and entry
  // arrays' capacity, and key arena used and its length. Scalars, not an object: every replayed
  // step's charge asks this per index.
  heldKeys: number,
  keyCapacity: number,
  slots: number,
  heldEntries: number,
  entryCapacity: number,
  arenaUsed: number,
  arena: number,
  keys: number,
  entries: number,
  keyBytes: number,
  out?: DeltaOverlap,
): number {
  const k = grownTo(keyCapacity, heldKeys + keys),
    s = grownTo(slots, 2 * (heldKeys + keys)),
    e = grownTo(entryCapacity, heldEntries + entries),
    a = grownTo(arena, arenaUsed + keyBytes);
  const growth =
    (k - keyCapacity) * 5 * 4 + (s - slots) * 4 + (e - entryCapacity) * ENTRY_BYTES + (a - arena);
  // The replaced arrays of one resize, at most half its final size: the largest of those.
  const overlap = Math.max(
    k > keyCapacity ? (k / 2) * 5 * 4 : 0,
    s > slots ? (s / 2) * 4 : 0,
    e > entryCapacity ? (e / 2) * ENTRY_BYTES : 0,
    a > arena ? a / 2 : 0,
  );
  if (out !== undefined) out.overlap = overlap;
  return growth + overlap;
}

/** Where `KeyDelta.appendBytes` puts the replaced arrays of its largest resize, which its result
 * includes. */
export interface DeltaOverlap {
  overlap: number;
}

/** An array of `capacity` grown by doubling until it holds `needed` (from one slot when empty). */
function grownTo(capacity: number, needed: number): number {
  if (needed <= capacity) return capacity;
  // A released delta's arrays are empty: it grows from one slot, never from zero.
  let size = Math.max(1, capacity) * 2;
  while (size < needed) size *= 2;
  return size;
}

/** `KeyDelta.appendBytes` for a delta a new memtable creates (from its first key). */
export function freshDeltaAppendBytes(
  keys: number,
  entries: number,
  keyBytes: number,
  out?: DeltaOverlap,
): number {
  return deltaAppendBytes(0, 16, 64, 0, 16, 0, 256, keys, entries, keyBytes, out);
}

/** Six big-endian bytes, zero padded, fit exactly in a JS integer. Ties still compare bytes. */
function orderPrefix(bytes: Uint8Array, start: number, end: number): number {
  const len = end - start;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (len === 5) {
    return (
      ((((bytes[start] as number) << 24) |
        ((bytes[start + 1] as number) << 16) |
        ((bytes[start + 2] as number) << 8) |
        (bytes[start + 3] as number)) >>>
        0) *
        65536 +
      ((bytes[start + 4] as number) << 8)
    );
  }
  if (len >= 6) {
    return (
      ((((bytes[start] as number) << 24) |
        ((bytes[start + 1] as number) << 16) |
        ((bytes[start + 2] as number) << 8) |
        (bytes[start + 3] as number)) >>>
        0) *
        65536 +
      (((bytes[start + 4] as number) << 8) | (bytes[start + 5] as number))
    );
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  let prefix = 0;
  for (let at = start; at < start + 6; at++)
    prefix = prefix * 256 + (at < end ? (bytes[at] ?? 0) : 0);
  return prefix;
}

/** Exact initial allocation bytes of a `KeyDelta` constructed with `initial` and `objects`. */
export function keyDeltaInitialBytes(
  initial: { readonly keys: number; readonly entries: number; readonly arena: number },
  objects = 0,
): number {
  const keyCap = Math.max(1, initial.keys);
  const entryCap = Math.max(1, initial.entries);
  const arenaCap = Math.max(1, initial.arena);
  const minSlots = Math.max(8, Math.ceil((keyCap * 4) / 3));
  let slotCap = 8;
  while (slotCap < minSlots) slotCap *= 2;
  return slotCap * 4 + 5 * keyCap * 4 + arenaCap + entryCap * ENTRY_BYTES + objects;
}

/** Exact dimensions of the residual (non-own-put) entries of a `KeyDelta` over `[first, end)`. */
export interface ResidualPlan {
  readonly keys: number;
  readonly entries: number;
  readonly arena: number;
  /** True when copying residual entries in entry order inserts strictly ascending unique keys,
   * so `buildBulkOrderInSlices` takes its O(1)-memory linear fast path. */
  readonly ascendingLinear: boolean;
}

/**
 * Retained and peak-transient byte costs of `buildBulkOrderInSlices()` on a freshly copied
 * residual delta described by `plan`.
 */
export function residualOrderBytes(plan: ResidualPlan): {
  readonly retained: number;
  readonly peak: number;
} {
  if (plan.entries === 0) return { retained: 0, peak: 0 };
  if (plan.ascendingLinear) return { retained: ORDER_OBJECT_BYTES, peak: ORDER_OBJECT_BYTES };
  const leaves = Math.ceil(plan.entries / 64);
  const order = EMPTY_ORDER.growthBytes(leaves);
  const retained = ORDER_OBJECT_BYTES + order;
  // Phase 1 (sort): ORDER_OBJECT_BYTES + keyOrder + keySortBytes (freed before Phase 2).
  const sortPhase = ORDER_OBJECT_BYTES + plan.keys * 4 + keySortBytes(plan.keys);
  // Phase 2 (pack leaves): ORDER_OBJECT_BYTES + keyOrder + chainPeak + flushBuf + order.
  const maxChain = Math.max(1, plan.entries - plan.keys + 1);
  const chainCap = grownTo(64, maxChain);
  const chainPeak = chainCap > 64 ? chainCap * 4 + (chainCap / 2) * 4 : 64 * 4;
  const packPhase = ORDER_OBJECT_BYTES + plan.keys * 4 + chainPeak + 1024 * 4 + order;
  return { retained, peak: Math.max(sortPhase, packPhase) };
}

export class KeyDelta implements OrderHost {
  // Fields are TypeScript-private, not `#`: V8 defines a `#` field as a keyed store,
  // and an object past 12 fields stored outside it becomes a dictionary. Whether a delta's fields
  // fit inside it depends on whether its class's first instances outlived V8's sizing of them: when
  // they did not, a delta held about 1.6 KB of properties beyond its charge
  // (key-delta-layout.test.ts). Named fields stay fast either way; eslint.config.js refuses a `#`
  // field here. Its methods stay `#`.
  private readonly _charge: Charge;
  /** Retained arrays/ranges plus the workspaces of active traversals. */
  chargedBytes = 0;
  private _activeTraversals = 0;
  private _releaseRequested = false;

  /** Every backing capacity is paid before its constructor runs. */
  constructor(
    charge: Charge = UNCHARGED,
    /** Its objects' bytes charged beside its arrays (`KEY_DELTA_OBJECT_BYTES`, or 0). */
    objects = 0,
    /** Optional exact initial sizing (used for frozen residual deltas to avoid power-of-2 doubling). */
    initial?: { readonly keys: number; readonly entries: number; readonly arena: number },
  ) {
    this._charge = charge;
    let slotCap = 64;
    let keyCap = 16;
    let entryCap = 16;
    let arenaCap = 256;
    let bytes = INITIAL_BYTES;
    if (initial !== undefined) {
      keyCap = Math.max(1, initial.keys);
      entryCap = Math.max(1, initial.entries);
      arenaCap = Math.max(1, initial.arena);
      const minSlots = Math.max(8, Math.ceil((keyCap * 4) / 3));
      slotCap = 8;
      while (slotCap < minSlots) slotCap *= 2;
      bytes = slotCap * 4 + 5 * keyCap * 4 + arenaCap + entryCap * ENTRY_BYTES;
    }
    this.#reserve(bytes + objects);
    try {
      this._slots = new Int32Array(slotCap);
      this._mask = slotCap - 1;
      this._hashes = new Int32Array(keyCap);
      this._bloomHashes = new Int32Array(keyCap);
      this._keyStart = new Int32Array(keyCap);
      this._keyEnd = new Int32Array(keyCap);
      this._head = new Int32Array(keyCap);
      this._arena = new Uint8Array(arenaCap);
      this._rowIds = new Float64Array(entryCap);
      this._seqs = new Float64Array(entryCap);
      this._tombstones = new Uint8Array(entryCap);
      this._next = new Int32Array(entryCap);
      this._keyOf = new Int32Array(entryCap);
    } catch (error) {
      this.#releaseRetained();
      throw error;
    }
  }

  #reserve(bytes: number, charge: Charge = this._charge): void {
    if (bytes === 0) return;
    charged(charge, bytes);
    this.chargedBytes += bytes;
  }

  #free(bytes: number, charge: Charge = this._charge): void {
    if (bytes === 0) return;
    charge.free(bytes);
    this.chargedBytes -= bytes;
  }

  /** Idempotent. A suspended traversal retains the arrays until its last use settles. */
  releaseCharge(): void {
    if (this._releaseRequested) return;
    this._releaseRequested = true;
    if (this._activeTraversals === 0) this.#releaseRetained();
  }

  #releaseRetained(): void {
    this.#free(this.chargedBytes);
  }

  private _slots: Int32Array;
  private _mask: number;
  private _hashes: Int32Array;
  private _bloomHashes: Int32Array;
  private readonly _computed = { first: 0, second: 0 };
  private _keyStart: Int32Array;
  private _keyEnd: Int32Array;
  private _head: Int32Array;
  private _arena: Uint8Array;
  private _arenaUsed = 0;
  private _maxKeyBytes = 0;
  get maxKeyBytes(): number {
    return this._maxKeyBytes;
  }
  keyCount = 0;
  /** All allocated key slots, including those retained after rollback, are ascending. */
  private _ascendingKeys = true;
  private _lastPrefix: number | null = null;
  /** Entries below this bound are distinct ascending slots, entry id = key slot. */
  private _ascendingEntryPrefix = 0;
  get ascendingEntryPrefix(): number {
    return this._ascendingEntryPrefix;
  }
  get ascendingKeys(): boolean {
    return this._ascendingKeys;
  }
  private _rowIds: Float64Array;
  private _seqs: Float64Array;
  private _tombstones: Uint8Array;
  private _next: Int32Array;
  private _keyOf: Int32Array;
  entryCount = 0;
  private _committedCount = 0;
  private _committedMin = Infinity;
  private _committedMax = 0;
  private _minSeq = Infinity;
  private _maxSeq = 0;
  private _seqBoundsValid = true;
  private _hasPopped = false;

  /** Bytes held (charged). */
  get bytes(): number {
    return this.chargedBytes;
  }

  /** Key slot of `key[start … end)`, or −1. A supplied hash must be seed-0 XXH32 of this exact range. */
  find(key: Uint8Array, start = 0, end = key.length, hash = xxHash32(key, 0, start, end)): number {
    hash |= 0;
    let slot = hash & this._mask;
    for (;;) {
      const entry = this._slots[slot] ?? 0;
      if (entry === 0) return -1;
      const index = entry - 1;
      if (this._hashes[index] === hash && this.#sameKey(index, key, start, end)) return index;
      slot = (slot + 1) & this._mask;
    }
  }

  #sameKey(index: number, key: Uint8Array, start: number, end: number): boolean {
    const keyStart = this._keyStart[index] ?? 0;
    const length = (this._keyEnd[index] ?? 0) - keyStart;
    if (length !== end - start) return false;
    const arena = this._arena;
    if (length === 5) {
      return (
        arena[keyStart] === key[start] &&
        arena[keyStart + 1] === key[start + 1] &&
        arena[keyStart + 2] === key[start + 2] &&
        arena[keyStart + 3] === key[start + 3] &&
        arena[keyStart + 4] === key[start + 4]
      );
    }
    if (length === 9) {
      return (
        arena[keyStart] === key[start] &&
        arena[keyStart + 1] === key[start + 1] &&
        arena[keyStart + 2] === key[start + 2] &&
        arena[keyStart + 3] === key[start + 3] &&
        arena[keyStart + 4] === key[start + 4] &&
        arena[keyStart + 5] === key[start + 5] &&
        arena[keyStart + 6] === key[start + 6] &&
        arena[keyStart + 7] === key[start + 7] &&
        arena[keyStart + 8] === key[start + 8]
      );
    }
    for (let k = 0; k < length; k++) if (arena[keyStart + k] !== key[start + k]) return false;
    return true;
  }

  /** Lowest seq among entries `0 … entryCount − 1`, or Infinity when empty. O(1) in common paths. */
  minSeq(): number {
    if (this.entryCount === 0) return Infinity;
    if (!this._seqBoundsValid) this.#recomputeSeqBounds();
    return this._minSeq;
  }

  /** Highest seq among entries `0 … entryCount − 1`, or 0 when empty. O(1) in common paths. */
  maxSeq(): number {
    if (this.entryCount === 0) return 0;
    if (!this._seqBoundsValid) this.#recomputeSeqBounds();
    return this._maxSeq;
  }

  #recordSeq(entryBase: number, seq: number): void {
    if (seq < PENDING_BASE) {
      if (entryBase === this._committedCount) {
        if (seq < this._committedMin) this._committedMin = seq;
        if (seq > this._committedMax) this._committedMax = seq;
        this._committedCount = this.entryCount;
      } else {
        this._committedCount = -1;
        this._committedMin = Infinity;
        this._committedMax = 0;
      }
    }
    if (this._seqBoundsValid) {
      if (seq < this._minSeq) this._minSeq = seq;
      if (seq > this._maxSeq) this._maxSeq = seq;
    }
  }

  #recomputeSeqBounds(): void {
    const start = this._committedCount > 0 ? this._committedCount : 0;
    let min = start > 0 ? this._committedMin : Infinity;
    let max = start > 0 ? this._committedMax : 0;
    const seqs = this._seqs;
    for (let i = start; i < this.entryCount; i++) {
      const s = seqs[i] ?? 0;
      if (s < min) min = s;
      if (s > max) max = s;
    }
    this._minSeq = min;
    this._maxSeq = max;
    this._seqBoundsValid = true;
  }

  /** The newest entry of key slot `keySlot`, or −1. */
  head(keySlot: number): number {
    return this._head[keySlot] ?? -1;
  }

  nextEntry(entry: number): number {
    return this._next[entry] ?? -1;
  }

  rowId(entry: number): number {
    return this._rowIds[entry] ?? 0;
  }

  seq(entry: number): number {
    return this._seqs[entry] ?? 0;
  }

  isTombstone(entry: number): boolean {
    return this._tombstones[entry] === 1;
  }

  /**
   * The arena holding every key slot's bytes at `keyStart … keyEnd` (a later growth copies them
   * to a new arena; bytes already written never change).
   */
  keyArena(): Uint8Array {
    return this._arena;
  }

  keyStart(keySlot: number): number {
    return this._keyStart[keySlot] ?? 0;
  }

  keyEnd(keySlot: number): number {
    return this._keyEnd[keySlot] ?? 0;
  }

  keyBytes(keySlot: number): Uint8Array {
    return this._arena.subarray(this._keyStart[keySlot] ?? 0, this._keyEnd[keySlot] ?? 0);
  }

  private _ordered: OrderedEntries | null = null;

  /** Maintained on writes: no first-page sort or traversal workspace. */
  ordered(): OrderedEntries | null {
    return this._ordered;
  }

  /** A cursor retains the delta's paid arrays even if its owning view is released during I/O. */
  retain(): () => void {
    if (this._releaseRequested) throw new RangeError("A released delta cannot be retained");
    this._activeTraversals++;
    let live = true;
    return () => {
      if (!live) return;
      live = false;
      if (--this._activeTraversals === 0 && this._releaseRequested) this.#releaseRetained();
    };
  }

  /** `OrderHost` (its order charges and compares through its delta). */
  orderAllocate(bytes: number): boolean {
    this.#reserve(bytes);
    return true;
  }
  orderFree(bytes: number): void {
    this.#free(bytes);
  }
  orderCompare(a: number, b: number): number {
    return this.#compareEntry(a, b);
  }

  #compareEntry(a: number, b: number): number {
    const ka = this._keyOf[a] ?? 0,
      kb = this._keyOf[b] ?? 0;
    if (ka !== kb) {
      if (this._ascendingKeys) return ka - kb;
      const c = compareBytes(
        this._arena,
        this._keyStart[ka] ?? 0,
        this._keyEnd[ka] ?? 0,
        this._arena,
        this._keyStart[kb] ?? 0,
        this._keyEnd[kb] ?? 0,
      );
      if (c !== 0) return c;
    }
    return (
      (this._rowIds[a] ?? 0) - (this._rowIds[b] ?? 0) ||
      (this._tombstones[a] ?? 0) - (this._tombstones[b] ?? 0) ||
      a - b
    );
  }

  /** Adds an entry for `key[start … end)` at the head of its chain; returns the entry index. */
  add(
    key: Uint8Array,
    start: number,
    end: number,
    rowId: number,
    seq: number,
    tombstone: boolean,
  ): number {
    hashKey(key, start, end, this._computed);
    const hash = this._computed.first | 0,
      bloomHash = this._computed.second | 0;
    let keySlot = this.find(key, start, end, hash);
    const newKey = keySlot < 0;
    if (newKey) keySlot = this.#insertKey(key, start, end, hash, bloomHash);
    return this.#addEntry(keySlot, rowId, seq, tombstone, newKey);
  }

  /**
   * Adds an entry into a pre-sized delta without updating `OrderedEntries` per entry or rehashing
   * below 0.75 load. Optional precomputed `(hash, bloomHash)` avoids rehashing copied keys.
   * Caller must finalize with `buildBulkOrder()` or `buildBulkOrderInSlices()` before exposing
   * the delta to range scans.
   */
  addUnorderedExact(
    key: Uint8Array,
    start: number,
    end: number,
    rowId: number,
    seq: number,
    tombstone: boolean,
    preHash?: number,
    preBloomHash?: number,
  ): number {
    let hash: number;
    let bloomHash: number;
    if (preHash !== undefined && preBloomHash !== undefined) {
      hash = preHash | 0;
      bloomHash = preBloomHash | 0;
    } else {
      hashKey(key, start, end, this._computed);
      hash = this._computed.first | 0;
      bloomHash = this._computed.second | 0;
    }
    let slot = hash & this._mask;
    let keySlot = -1;
    const slots = this._slots;
    for (;;) {
      const existing = slots[slot] ?? 0;
      if (existing === 0) break;
      const idx = existing - 1;
      if (this._hashes[idx] === hash && this.#sameKey(idx, key, start, end)) {
        keySlot = idx;
        break;
      }
      slot = (slot + 1) & this._mask;
    }
    if (keySlot < 0) keySlot = this.#insertKey(key, start, end, hash, bloomHash, false, true, slot);
    const entry = this.entryCount;
    if (entry >= this._rowIds.length) this.#growEntries();
    this._rowIds[entry] = rowId;
    this._seqs[entry] = seq;
    this._tombstones[entry] = tombstone ? 1 : 0;
    this._next[entry] = this._head[keySlot] ?? -1;
    this._keyOf[entry] = keySlot;
    this._head[keySlot] = entry;
    this.entryCount = entry + 1;
    this.#recordSeq(entry, seq);
    return entry;
  }

  /** Counts residual (non-own-put) keys, entries, and arena bytes for `[first, end)` directly over backing arrays. */
  async residualStats(first: number, end: number, check?: () => void): Promise<ResidualPlan> {
    const rowIds = this._rowIds;
    const tombstones = this._tombstones;
    const starts = this._keyStart;
    const ends = this._keyEnd;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (this._ascendingKeys) {
      const keyOf = this._keyOf;
      const count = this.entryCount;
      let prevSlot = -1;
      let residualKeys = 0;
      let residualArena = 0;
      let ascendingLinear = true;
      for (let at = 0; at < count; at++) {
        if ((at & 2047) === 2047 && taskClock.due()) {
          await yieldTask();
          check?.();
        }
        if ((tombstones[at] as number) === 0) {
          const rowId = rowIds[at] as number;
          if (rowId >= first && rowId < end) continue;
        }
        const slot = keyOf[at] as number;
        if (slot <= prevSlot) {
          ascendingLinear = false;
          break;
        }
        prevSlot = slot;
        residualKeys++;
        residualArena += (ends[slot] as number) - (starts[slot] as number);
      }
      if (ascendingLinear) {
        return {
          keys: residualKeys,
          entries: residualKeys,
          arena: residualArena,
          ascendingLinear: true,
        };
      }
    }
    const heads = this._head;
    const nexts = this._next;
    const keyCount = this.keyCount;
    let residualKeys = 0;
    let residualEntries = 0;
    let residualArena = 0;
    for (let slot = 0; slot < keyCount; slot++) {
      if ((slot & 2047) === 2047 && taskClock.due()) {
        await yieldTask();
        check?.();
      }
      let kept = 0;
      for (let at = heads[slot] as number; at >= 0; at = nexts[at] as number) {
        const rowId = rowIds[at] as number;
        if ((tombstones[at] as number) === 0 && rowId >= first && rowId < end) continue;
        kept++;
      }
      if (kept > 0) {
        residualKeys++;
        residualEntries += kept;
        residualArena += (ends[slot] as number) - (starts[slot] as number);
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return {
      keys: residualKeys,
      entries: residualEntries,
      arena: residualArena,
      ascendingLinear: false,
    };
  }

  /**
   * Copies every residual (non-own-put) entry of `this` into pre-sized `next`, recording
   * `oldEntry → newEntry` in `entries`. Accesses backing arrays directly to avoid per-entry
   * accessor and hash recomputation overhead, slicing on `taskClock.due()`.
   */
  async copyResidualInto(
    next: KeyDelta,
    first: number,
    end: number,
    entries: Int32Array,
    check?: () => void,
  ): Promise<void> {
    const arena = this._arena;
    const rowIds = this._rowIds;
    const tombstones = this._tombstones;
    const keyOf = this._keyOf;
    const seqs = this._seqs;
    const starts = this._keyStart;
    const ends = this._keyEnd;
    const hashes = this._hashes;
    const bloomHashes = this._bloomHashes;
    const count = this.entryCount;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    for (let at = 0; at < count; at++) {
      if ((at & 1023) === 1023 && taskClock.due()) {
        await yieldTask();
        check?.();
      }
      const tomb = (tombstones[at] as number) === 1;
      const rowId = rowIds[at] as number;
      if (!tomb && rowId >= first && rowId < end) continue;
      const slot = keyOf[at] as number;
      entries[at] = next.addUnorderedExact(
        arena,
        starts[slot] as number,
        ends[slot] as number,
        rowId,
        seqs[at] as number,
        tomb,
        hashes[slot],
        bloomHashes[slot],
      );
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  }

  /** Adds an entry for key slot `keySlot`, which `find` returned for its key (replay reuses what
   * its pricing found, write/step-charge.ts `KeyLookup`); returns the entry index. */
  addHeld(keySlot: number, rowId: number, seq: number): number {
    if (keySlot < 0 || keySlot >= this.keyCount)
      throw new RangeError("Not a key slot of this delta");
    return this.#addEntry(keySlot, rowId, seq, false, false);
  }

  /**
   * Validates a strictly ascending batch of keys in normal equality form (fast word paths for
   * uniform 5-byte INT/DATE and 9-byte DOUBLE/BIGINT/TIMESTAMP keys, plus general variable-length
   * byte comparison for TEXT and composite keys). Exactly one byte boundary check joins prior
   * keys, and all validation precedes mutation. Duplicates or disorder return false for ordinary
   * `addBatch`.
   */
  addOrderedBatch(
    bytes: Uint8Array,
    offsets: Int32Array,
    count: number,
    rowId: number,
    seq: number,
  ): boolean {
    if (
      !this._ascendingKeys ||
      count === 0 ||
      (this._ordered !== null ? !this._ordered.canAddLinear(this.entryCount) : this.entryCount > 0)
    )
      return false;
    const first = offsets[0] ?? 0;
    const firstEnd = offsets[1] ?? 0;
    const firstWidth = firstEnd - first;
    if (firstWidth <= 0 || first < 0 || firstEnd > bytes.length) return false;
    const tag = bytes[first];
    let fixedWidth = firstWidth === 5 || firstWidth === 9 ? firstWidth : 0;
    let contiguous = true;
    let totalKeyBytes = 0;
    let maxWidth = firstWidth;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (fixedWidth === 5) {
      let previous = -1;
      let expectedStart = first;
      for (let k = 0; k < count; k++) {
        const start = offsets[k] as number,
          end = offsets[k + 1] as number;
        if (start < 0 || end > bytes.length || bytes[start] !== tag) return false;
        if (end - start !== 5) {
          fixedWidth = 0;
          break;
        }
        if (start !== expectedStart) contiguous = false;
        expectedStart = end;
        const word =
          (((bytes[start + 1] as number) << 24) |
            ((bytes[start + 2] as number) << 16) |
            ((bytes[start + 3] as number) << 8) |
            (bytes[start + 4] as number)) >>>
          0;
        if (word <= previous) return false;
        previous = word;
      }
      if (fixedWidth === 5) totalKeyBytes = count * 5;
    } else if (fixedWidth === 9) {
      let prevHi = -1;
      let prevLo = 0;
      let expectedStart = first;
      for (let k = 0; k < count; k++) {
        const start = offsets[k] as number,
          end = offsets[k + 1] as number;
        if (start < 0 || end > bytes.length || bytes[start] !== tag) return false;
        if (end - start !== 9) {
          fixedWidth = 0;
          break;
        }
        if (start !== expectedStart) contiguous = false;
        expectedStart = end;
        const hi =
          (((bytes[start + 1] as number) << 24) |
            ((bytes[start + 2] as number) << 16) |
            ((bytes[start + 3] as number) << 8) |
            (bytes[start + 4] as number)) >>>
          0;
        const lo =
          (((bytes[start + 5] as number) << 24) |
            ((bytes[start + 6] as number) << 16) |
            ((bytes[start + 7] as number) << 8) |
            (bytes[start + 8] as number)) >>>
          0;
        if (hi < prevHi || (hi === prevHi && lo <= prevLo)) return false;
        prevHi = hi;
        prevLo = lo;
      }
      if (fixedWidth === 9) totalKeyBytes = count * 9;
    }
    if (fixedWidth === 0) {
      contiguous = true;
      totalKeyBytes = 0;
      maxWidth = 0;
      let expectedStart = first;
      let prevStart = 0;
      let prevEnd = 0;
      for (let k = 0; k < count; k++) {
        const start = offsets[k] as number,
          end = offsets[k + 1] as number;
        const len = end - start;
        if (len <= 0 || start < 0 || end > bytes.length || bytes[start] !== tag) return false;
        if (k > 0 && compareBytes(bytes, prevStart, prevEnd, bytes, start, end) >= 0) return false;
        if (start !== expectedStart) contiguous = false;
        expectedStart = end;
        totalKeyBytes += len;
        if (len > maxWidth) maxWidth = len;
        prevStart = start;
        prevEnd = end;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    if (
      this.keyCount > 0 &&
      compareBytes(
        this._arena,
        this.keyStart(this.keyCount - 1),
        this.keyEnd(this.keyCount - 1),
        bytes,
        first,
        firstEnd,
      ) >= 0
    )
      return false;
    const keyBase = this.keyCount;
    const entryBase = this.entryCount;
    // Grow all backing arrays once to the exact doubled target (matching deltaAppendBytes peak).
    if (keyBase + count > this._hashes.length) this.#growKeysTo(keyBase + count);
    if ((keyBase + count) * 2 > this._slots.length) {
      let slotSize = Math.max(1, this._slots.length) * 2;
      while (slotSize < (keyBase + count) * 2) slotSize *= 2;
      this.#rehash(slotSize);
    }
    if (this._arenaUsed + totalKeyBytes > this._arena.length) {
      let size = Math.max(1, this._arena.length) * 2;
      while (size < this._arenaUsed + totalKeyBytes) size *= 2;
      const freed = this._arena.byteLength;
      this.#reserve(size);
      try {
        const grown = new Uint8Array(size);
        grown.set(this._arena.subarray(0, this._arenaUsed));
        this._arena = grown;
      } catch (error) {
        this.#free(size);
        throw error;
      }
      this.#free(freed);
    }
    if (entryBase + count > this._rowIds.length) this.#growEntriesTo(entryBase + count);
    if (this._ordered === null) {
      this.#reserve(ORDER_OBJECT_BYTES);
      this._ordered = new OrderedEntries(this);
    }
    const arenaBase = this._arenaUsed;
    const arena = this._arena;
    if (contiguous) {
      arena.set(bytes.subarray(first, first + totalKeyBytes), arenaBase);
    } else if (fixedWidth > 0) {
      for (let k = 0; k < count; k++) {
        const start = offsets[k] ?? 0;
        copyRange(arena, arenaBase + k * fixedWidth, bytes, start, start + fixedWidth);
      }
    } else {
      let dst = arenaBase;
      for (let k = 0; k < count; k++) {
        const start = offsets[k] ?? 0;
        const end = offsets[k + 1] ?? 0;
        copyRange(arena, dst, bytes, start, end);
        dst += end - start;
      }
    }
    const slots = this._slots;
    const mask = this._mask;
    const hashes = this._hashes;
    const bloomHashes = this._bloomHashes;
    const keyStarts = this._keyStart;
    const keyEnds = this._keyEnd;
    const heads = this._head;
    const rowIds = this._rowIds;
    const seqs = this._seqs;
    const tombstones = this._tombstones;
    const nexts = this._next;
    const keyOfs = this._keyOf;
    const computed = this._computed;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    let kStart = arenaBase;
    for (let k = 0; k < count; k++) {
      const start = offsets[k] as number;
      const end = fixedWidth > 0 ? start + fixedWidth : (offsets[k + 1] as number);
      const len = end - start;
      hashKey(bytes, start, end, computed);
      const hash = computed.first | 0;
      const keyIdx = keyBase + k;
      const entry = entryBase + k;
      hashes[keyIdx] = hash;
      bloomHashes[keyIdx] = computed.second | 0;
      keyStarts[keyIdx] = kStart;
      kStart += len;
      keyEnds[keyIdx] = kStart;
      heads[keyIdx] = entry;
      let slot = hash & mask;
      while ((slots[slot] as number) !== 0) slot = (slot + 1) & mask;
      slots[slot] = keyIdx + 1;
      rowIds[entry] = rowId + k;
      seqs[entry] = seq;
      tombstones[entry] = 0;
      nexts[entry] = -1;
      keyOfs[entry] = keyIdx;
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this._lastPrefix = null;
    this._arenaUsed = arenaBase + totalKeyBytes;
    if (maxWidth > this._maxKeyBytes) this._maxKeyBytes = maxWidth;
    this.keyCount = keyBase + count;
    this.entryCount = entryBase + count;
    this.#recordSeq(entryBase, seq);
    if (entryBase === this._ascendingEntryPrefix && keyBase === entryBase) {
      this._ascendingEntryPrefix = entryBase + count;
    }
    if (!this._ordered.addLinearBatch(entryBase, count)) {
      throw new KeyDeltaInvariantError("Ordered linear batch invariant violated");
    }
    return true;
  }

  /**
   * Bulk-inserts a batch of non-tombstone entries into a fresh backfill delta without maintaining
   * `OrderedEntries` per row; the caller must finalize with `buildBulkOrder()` before exposing
   * the delta to range scans.
   */
  addUnorderedBatch(
    bytes: Uint8Array,
    offsets: Int32Array,
    count: number,
    rowIds: readonly number[] | number,
    rowOffset: number,
    seq: number,
    skip?: (k: number) => boolean,
  ): void {
    if (count === 0) return;
    if (this._ordered !== null) {
      for (let k = 0; k < count; k++) {
        if (skip?.(k) === true) continue;
        const rowId =
          typeof rowIds === "number" ? rowIds + rowOffset + k : (rowIds[rowOffset + k] ?? 0);
        this.add(bytes, offsets[k] ?? 0, offsets[k + 1] ?? 0, rowId, seq, false);
      }
      return;
    }
    const entryBase = this.entryCount;
    if (entryBase + count > this._rowIds.length) this.#growEntriesTo(entryBase + count);
    const computed = this._computed;
    const contiguous = typeof rowIds === "number";
    const baseRowId = contiguous ? rowIds + rowOffset : 0;
    const entryRowIds = this._rowIds;
    const entrySeqs = this._seqs;
    const entryTombstones = this._tombstones;
    const entryNext = this._next;
    const entryKeyOf = this._keyOf;
    let entry = this.entryCount;
    try {
      for (let k = 0; k < count; k++) {
        if (skip?.(k) === true) continue;
        const start = offsets[k] ?? 0;
        const end = offsets[k + 1] ?? 0;
        hashKey(bytes, start, end, computed);
        const hash = computed.first | 0;
        const bloomHash = computed.second | 0;
        const slots = this._slots;
        const hashes = this._hashes;
        const mask = this._mask;
        let slot = hash & mask;
        let keySlot = -1;
        for (;;) {
          const existing = slots[slot] ?? 0;
          if (existing === 0) break;
          const idx = existing - 1;
          if (hashes[idx] === hash && this.#sameKey(idx, bytes, start, end)) {
            keySlot = idx;
            break;
          }
          slot = (slot + 1) & mask;
        }
        if (keySlot < 0)
          keySlot = this.#insertKey(bytes, start, end, hash, bloomHash, false, false, slot);
        entryRowIds[entry] = contiguous ? baseRowId + k : (rowIds[rowOffset + k] ?? 0);
        entrySeqs[entry] = seq;
        entryTombstones[entry] = 0;
        entryNext[entry] = this._head[keySlot] ?? -1;
        entryKeyOf[entry] = keySlot;
        this._head[keySlot] = entry;
        entry++;
      }
    } finally {
      this.entryCount = entry;
    }
    if (this.entryCount > entryBase) this.#recordSeq(entryBase, seq);
  }

  /**
   * Adds an entry for each key `offsets[k] … offsets[k + 1]` of `bytes`, as `add` would one at a
   * time, but places the new entries in key order together: they are sorted by their first
   * distinguishing bytes and merged leaf by leaf. `rowIds` lists the rows' ids from `rowOffset`, or
   * is the first of consecutive ids. `skip` names keys that get no entry (a NULL). All of a slice
   * of `BATCH_ENTRIES` is in, or, when memory is refused, none of it is.
   */
  addBatch(
    bytes: Uint8Array,
    offsets: Int32Array,
    count: number,
    rowIds: readonly number[] | number,
    rowOffset: number,
    seq: number,
    tombstone: boolean,
    skip?: (k: number) => boolean,
  ): void {
    for (let from = 0; from < count; from += BATCH_ENTRIES) {
      const to = Math.min(count, from + BATCH_ENTRIES);
      this.#addSlice(bytes, offsets, from, to, rowIds, rowOffset, seq, tombstone, skip);
    }
  }

  #addSlice(
    bytes: Uint8Array,
    offsets: Int32Array,
    from: number,
    to: number,
    rowIds: readonly number[] | number,
    rowOffset: number,
    seq: number,
    tombstone: boolean,
    skip: ((k: number) => boolean) | undefined,
  ): void {
    const entryBase = this.entryCount;
    const prefixBase = this._ascendingEntryPrefix;
    const computed = this._computed;
    const mark = tombstone ? 1 : 0;
    // Whether every entry so far opened the next key of an ascending arena: then the slice sorts
    // after all there is, in the order it was added.
    let after = true;
    try {
      if (this._ordered === null) {
        this.#reserve(ORDER_OBJECT_BYTES);
        this._ordered = new OrderedEntries(this);
      }
      for (let k = from; k < to; k++) {
        if (skip?.(k) === true) continue;
        const start = offsets[k] ?? 0;
        const end = offsets[k + 1] ?? 0;
        hashKey(bytes, start, end, computed);
        const hash = computed.first | 0;
        const bloomHash = computed.second | 0;
        let slot = hash & this._mask;
        let keySlot = -1;
        const slots = this._slots;
        for (;;) {
          const existing = slots[slot] ?? 0;
          if (existing === 0) break;
          const idx = existing - 1;
          if (this._hashes[idx] === hash && this.#sameKey(idx, bytes, start, end)) {
            keySlot = idx;
            break;
          }
          slot = (slot + 1) & this._mask;
        }
        const newKey = keySlot < 0;
        if (newKey)
          keySlot = this.#insertKey(bytes, start, end, hash, bloomHash, false, false, slot);
        const entry = this.entryCount;
        if (entry >= this._rowIds.length) this.#growEntries();
        this._rowIds[entry] =
          typeof rowIds === "number" ? rowIds + rowOffset + k : (rowIds[rowOffset + k] ?? 0);
        this._seqs[entry] = seq;
        this._tombstones[entry] = mark;
        this._next[entry] = this._head[keySlot] ?? -1;
        this._keyOf[entry] = keySlot;
        this._head[keySlot] = entry;
        this.entryCount = entry + 1;
        if (!newKey || !this._ascendingKeys) after = false;
        else if (entry === this._ascendingEntryPrefix && keySlot === entry)
          this._ascendingEntryPrefix++;
      }
      this.#orderSlice(entryBase, this.entryCount - entryBase, after);
    } catch (error) {
      for (let entry = this.entryCount - 1; entry >= entryBase; entry--) {
        if (this._ordered?.has(entry) === true) this._ordered.remove(entry);
        const keySlot = this._keyOf[entry] ?? 0;
        this._head[keySlot] = this._next[entry] ?? -1;
      }
      // Its keys keep their slots, as a popped entry's do.
      if (this.entryCount > entryBase) this._hasPopped = true;
      this.entryCount = entryBase;
      this._ascendingEntryPrefix = prefixBase;
      throw error;
    }
    if (this.entryCount > entryBase) this.#recordSeq(entryBase, seq);
  }

  /** Puts entries `base … base + count − 1` in the order; `after`: each sorts after all before. */
  #orderSlice(base: number, count: number, after: boolean): void {
    const ordered = this._ordered;
    if (ordered === null || count === 0) return;
    if (count < 4) {
      for (let k = 0; k < count; k++) ordered.add(base + k, after);
      return;
    }
    if (after) {
      if (ordered.addLinearBatch(base, count)) return;
      for (let k = 0; k < count; k++) SLICE_ORDER[k] = base + k;
      ordered.appendSortedBatch(SLICE_ORDER, count);
      return;
    }
    let preSorted = true;
    if (this._ascendingKeys) {
      const keyOf = this._keyOf;
      let prevKey = keyOf[base] ?? 0;
      for (let k = 1; k < count; k++) {
        const entry = base + k;
        const key = keyOf[entry] ?? 0;
        if (key < prevKey || (key === prevKey && this.#compareEntry(entry - 1, entry) > 0)) {
          preSorted = false;
          break;
        }
        prevKey = key;
      }
    } else {
      for (let k = 1; k < count; k++) {
        if (this.#compareEntry(base + k - 1, base + k) > 0) {
          preSorted = false;
          break;
        }
      }
    }
    if (preSorted) {
      for (let k = 0; k < count; k++) SLICE_ORDER[k] = base + k;
    } else {
      this.#sortSlice(base, count);
    }
    // Repeats of one key in row order are an implicit run too, as `OrderedEntries.add` keeps them.
    if (ordered.canAddLinear(base) && (base === 0 || this.#compareEntry(base - 1, base) < 0)) {
      let k = 0;
      while (k < count && SLICE_ORDER[k] === base + k) k++;
      if (k === count && ordered.addLinearBatch(base, count)) return;
    }
    ordered.mergeSortedBatch(SLICE_ORDER, count);
  }

  /**
   * Leaves entries `base … base + count − 1` in key order in `SLICE_ORDER`. Each sorts as one
   * number: when keys were inserted in ascending order, `keyOf` itself is monotonic; otherwise the
   * five bytes after the prefix every key of the slice shares, then its place in the slice.
   * Entries those numbers do not tell apart are compared whole.
   */
  #sortSlice(base: number, count: number): void {
    const keyOf = this._keyOf;
    if (this._ascendingKeys && this.keyCount <= 4_194_303) {
      for (let k = 0; k < count; k++) {
        SLICE_KEYS[k] = (keyOf[base + k] ?? 0) * BATCH_ENTRIES + k;
      }
    } else {
      const arena = this._arena,
        starts = this._keyStart,
        ends = this._keyEnd;
      const first = keyOf[base] ?? 0,
        firstStart = starts[first] ?? 0;
      let shared = (ends[first] ?? 0) - firstStart;
      for (let k = 1; k < count && shared > 0; k++) {
        const slot = keyOf[base + k] ?? 0,
          start = starts[slot] ?? 0;
        const most = Math.min(shared, (ends[slot] ?? 0) - start);
        let same = 0;
        while (same < most && arena[start + same] === arena[firstStart + same]) same++;
        shared = same;
      }
      for (let k = 0; k < count; k++) {
        const slot = keyOf[base + k] ?? 0,
          end = ends[slot] ?? 0,
          at = (starts[slot] ?? 0) + shared;
        const high = at < end ? (arena[at] ?? 0) : 0;
        const low =
          ((at + 1 < end ? (arena[at + 1] ?? 0) : 0) << 24) |
          ((at + 2 < end ? (arena[at + 2] ?? 0) : 0) << 16) |
          ((at + 3 < end ? (arena[at + 3] ?? 0) : 0) << 8) |
          (at + 4 < end ? (arena[at + 4] ?? 0) : 0);
        SLICE_KEYS[k] = (high * 0x1_0000_0000 + (low >>> 0)) * BATCH_ENTRIES + k;
      }
    }
    SLICE_KEYS.subarray(0, count).sort();
    let runFrom = 0,
      runKey = -1,
      runSorted = true;
    const compare = (a: number, b: number): number => this.#compareEntry(a, b);
    for (let k = 0; k < count; k++) {
      const packed = SLICE_KEYS[k] ?? 0;
      const key = Math.floor(packed / BATCH_ENTRIES);
      const entry = base + (packed - key * BATCH_ENTRIES);
      SLICE_ORDER[k] = entry;
      if (key === runKey) {
        if (runSorted && this.#compareEntry(SLICE_ORDER[k - 1] ?? 0, entry) > 0) runSorted = false;
        continue;
      }
      if (!runSorted) SLICE_ORDER.subarray(runFrom, k).sort(compare);
      runFrom = k;
      runKey = key;
      runSorted = true;
    }
    if (!runSorted) SLICE_ORDER.subarray(runFrom, count).sort(compare);
  }

  /** Upper bound on transient + retained bytes `buildBulkOrder()` may reserve from `_charge`. */
  bulkOrderBytes(): number {
    if (this._ordered !== null || this.entryCount === 0) return 0;
    const order = this.orderBytes(this.entryCount);
    const maxChain = this._hasPopped
      ? this.entryCount
      : Math.max(1, this.entryCount - this.keyCount + 1);
    const chainCap = grownTo(64, maxChain);
    const chainPeak = chainCap > 64 ? chainCap * 4 + (chainCap / 2) * 4 : 64 * 4;
    return order + this.keyCount * 4 + keySortBytes(this.keyCount) + 1024 * 4 + chainPeak;
  }

  /**
   * Builds `OrderedEntries` once after a bulk backfill (`addUnorderedBatch`): sorts only the
   * distinct key slots (`keyCount`), then packs each key's entry chain in ascending `(key, rowId)`
   * order straight into 64/64 leaves.
   */
  buildBulkOrder(): void {
    const work = this.#bulkOrder();
    while (work.next().done !== true);
  }

  /** `buildBulkOrder`, giving up the task when it is due: nothing may add entries meanwhile. */
  async buildBulkOrderInSlices(check: () => void): Promise<void> {
    const work = this.#bulkOrder();
    try {
      while (work.next().done !== true)
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
    } finally {
      work.return(undefined);
    }
  }

  /** The first entry's key that another entry holds too, or null (a build's: no tombstones). */
  repeatedKey(): Uint8Array | null {
    if (this.entryCount === this.keyCount) return null;
    for (let entry = 0; entry < this.entryCount; entry++) {
      const slot = this.keyOf(entry);
      if (this.nextEntry(this.head(slot)) >= 0) return this.keyBytes(slot);
    }
    return null;
  }

  *#bulkOrder(): Generator<undefined, void, undefined> {
    if (this._ordered !== null || this.entryCount === 0) return;
    this.#reserve(ORDER_OBJECT_BYTES);
    const ordered = new OrderedEntries(this);
    this._ordered = ordered;
    let scratchBytes = 0,
      complete = false;
    try {
      if (this._ascendingKeys && this.keyCount === this.entryCount) {
        // Strictly ascending unique keys added in ascending rowId order: implicit linear prefix.
        let orderedRows = true;
        for (let k = 0; k < this.entryCount; k++) {
          if (this._keyOf[k] !== k) {
            orderedRows = false;
            break;
          }
        }
        if (orderedRows && ordered.addLinearBatch(0, this.entryCount)) {
          this._ascendingEntryPrefix = this.entryCount;
          complete = true;
          return;
        }
      }
      const keyCount = this.keyCount;
      const keyOrderBytes = keyCount * 4;
      this.#reserve(keyOrderBytes);
      scratchBytes += keyOrderBytes;
      const keyOrder = new Int32Array(keyCount);
      for (let i = 0; i < keyCount; i++) keyOrder[i] = i;
      if (!this._ascendingKeys && keyCount > 1) {
        const sortBytes = keySortBytes(keyCount);
        this.#reserve(sortBytes);
        scratchBytes += sortBytes;
        yield* sortKeySlotsInSlices(
          keyOrder,
          keySortScratch(keyCount),
          this._arena,
          this._keyStart,
          this._keyEnd,
        );
        this.#free(sortBytes);
        scratchBytes -= sortBytes;
      }
      const heads = this._head;
      const nexts = this._next;
      const rowIds = this._rowIds;
      const tombstones = this._tombstones;
      const initialChainBytes = 64 * 4;
      this.#reserve(initialChainBytes);
      scratchBytes += initialChainBytes;
      const flushBufBytes = 1024 * 4;
      this.#reserve(flushBufBytes);
      scratchBytes += flushBufBytes;
      const flushBuf = new Int32Array(1024);
      const state = {
        chain: new Int32Array(64),
        scratchBytes,
        keyIdx: 0,
        pendingChainLen: 0,
        pendingChainPos: 0,
        pendingAscendingRev: false,
      };
      const growChain = (): void => {
        const nextLen = state.chain.length * 2;
        const nextBytes = nextLen * 4;
        this.#reserve(nextBytes);
        state.scratchBytes += nextBytes;
        const grown = new Int32Array(nextLen);
        grown.set(state.chain);
        const prevBytes = state.chain.byteLength;
        state.chain = grown;
        this.#free(prevBytes);
        state.scratchBytes -= prevBytes;
      };
      const fillChunk = (): number => {
        let flushLen = 0;
        const flushCap = flushBuf.length;
        // Drain any remainder of a multi-entry chain that filled the previous flushBuf.
        if (state.pendingChainLen > 0) {
          const chain = state.chain;
          if (state.pendingAscendingRev) {
            let j = state.pendingChainPos;
            while (j >= 0 && flushLen < flushCap) flushBuf[flushLen++] = chain[j--] ?? 0;
            if (j >= 0) {
              state.pendingChainPos = j;
              return flushLen;
            }
          } else {
            let j = state.pendingChainPos;
            const end = state.pendingChainLen;
            while (j < end && flushLen < flushCap) flushBuf[flushLen++] = chain[j++] ?? 0;
            if (j < end) {
              state.pendingChainPos = j;
              return flushLen;
            }
          }
          state.pendingChainLen = 0;
        }
        let i = state.keyIdx;
        while (i < keyCount && flushLen < flushCap) {
          const keySlot = keyOrder[i++] ?? 0;
          const head = heads[keySlot] ?? -1;
          if (head < 0) continue;
          const second = nexts[head] ?? -1;
          if (second < 0) {
            flushBuf[flushLen++] = head;
            continue;
          }
          let len = 0;
          let ascendingRev = true;
          let prevRowId = Infinity;
          let prevEntry = Infinity;
          for (let e = head; e >= 0; e = nexts[e] ?? -1) {
            if (len === state.chain.length) growChain();
            state.chain[len++] = e;
            const r = rowIds[e] ?? 0;
            if (r > prevRowId || (r === prevRowId && e > prevEntry)) ascendingRev = false;
            prevRowId = r;
            prevEntry = e;
          }
          const chain = state.chain;
          if (ascendingRev) {
            let j = len - 1;
            while (j >= 0 && flushLen < flushCap) flushBuf[flushLen++] = chain[j--] ?? 0;
            if (j >= 0) {
              state.pendingChainLen = len;
              state.pendingChainPos = j;
              state.pendingAscendingRev = true;
              break;
            }
          } else {
            const slice = chain.subarray(0, len);
            slice.sort(
              (a, b) =>
                (rowIds[a] ?? 0) - (rowIds[b] ?? 0) ||
                (tombstones[a] ?? 0) - (tombstones[b] ?? 0) ||
                a - b,
            );
            let j = 0;
            while (j < len && flushLen < flushCap) flushBuf[flushLen++] = slice[j++] ?? 0;
            if (j < len) {
              state.pendingChainLen = len;
              state.pendingChainPos = j;
              state.pendingAscendingRev = false;
              break;
            }
          }
        }
        state.keyIdx = i;
        return flushLen;
      };
      try {
        for (;;) {
          const flushLen = fillChunk();
          if (flushLen === 0) break;
          ordered.appendSortedBatch(flushBuf, flushLen);
          if (flushLen === flushBuf.length) yield;
        }
      } finally {
        scratchBytes = state.scratchBytes;
      }
      complete = true;
    } finally {
      // Refused memory, or given up at a slice point.
      if (!complete) {
        ordered.release();
        this._ordered = null;
        this.#free(ORDER_OBJECT_BYTES);
      }
      this.#free(scratchBytes);
    }
  }

  #addEntry(
    keySlot: number,
    rowId: number,
    seq: number,
    tombstone: boolean,
    newKey: boolean,
  ): number {
    const entry = this.entryCount;
    if (entry >= this._rowIds.length) this.#growEntries();
    this._rowIds[entry] = rowId;
    this._seqs[entry] = seq;
    this._tombstones[entry] = tombstone ? 1 : 0;
    this._next[entry] = this._head[keySlot] ?? -1;
    this._keyOf[entry] = keySlot;
    if (this._ordered === null) {
      // The order object (64 B charged for about 400 retained, most of it the
      // charge object and closures an order no longer has).
      this.#reserve(ORDER_OBJECT_BYTES);
      this._ordered = new OrderedEntries(this);
    }
    // A fresh slot in an ascending key arena is greater than every previous entry's key.
    this._ordered.add(entry, newKey && this._ascendingKeys);
    if (entry === this._ascendingEntryPrefix && newKey && keySlot === entry && this._ascendingKeys)
      this._ascendingEntryPrefix++;
    this._head[keySlot] = entry;
    this.entryCount = entry + 1;
    this.#recordSeq(entry, seq);
    return entry;
  }

  /**
   * The most the order grows by when `entries` new entries are added: its object when it does not
   * exist yet, and the leaves they may open (one a new entry splits, at most a leaf per 32 beyond
   * the leaves there are, and one more). The step that adds them admits it (step-charge.ts
   * `deltaGrowth`).
   */
  orderBytes(entries: number): number {
    if (entries <= 0) return 0;
    const ordered = this._ordered;
    const leaves = Math.min(entries, (ordered?.leafCount ?? 0) + Math.ceil(entries / 32)) + 1;
    return (
      (ordered === null ? ORDER_OBJECT_BYTES : 0) + (ordered ?? EMPTY_ORDER).growthBytes(leaves)
    );
  }

  /** Removes the newest entry (`entryCount − 1`), which must be `entry`. */
  pop(entry: number): void {
    if (entry !== this.entryCount - 1)
      throw new RangeError("Key delta entries are removed newest first");
    const removed = this._seqs[entry] ?? 0;
    this._ascendingEntryPrefix = Math.min(this._ascendingEntryPrefix, entry);
    this._ordered?.remove(entry);
    const keySlot = this._keyOf[entry] ?? 0;
    this._head[keySlot] = this._next[entry] ?? -1;
    this.entryCount = entry;
    this._hasPopped = true;
    if (entry === 0) {
      this._committedCount = 0;
      this._committedMin = Infinity;
      this._committedMax = 0;
      this._minSeq = Infinity;
      this._maxSeq = 0;
      this._seqBoundsValid = true;
    } else if (entry < this._committedCount) {
      this._committedCount = -1;
      this._committedMin = Infinity;
      this._committedMax = 0;
      this._seqBoundsValid = false;
    } else if (entry === this._committedCount) {
      this._minSeq = this._committedMin;
      this._maxSeq = this._committedMax;
      this._seqBoundsValid = true;
    } else if (this._seqBoundsValid && (removed === this._minSeq || removed === this._maxSeq)) {
      this._seqBoundsValid = false;
    }
  }

  restamp(entry: number, seq: number): void {
    this.restampRange(entry, entry + 1, seq);
  }

  /** Restamps entries `from … to − 1`. */
  restampRange(from: number, to: number, seq: number): void {
    if (to <= from) return;
    this._seqs.fill(seq, from, to);
    if (from === 0 && to === this.entryCount) {
      if (seq < PENDING_BASE) {
        this._committedCount = to;
        this._committedMin = seq;
        this._committedMax = seq;
      } else {
        this._committedCount = 0;
        this._committedMin = Infinity;
        this._committedMax = 0;
      }
      this._minSeq = seq;
      this._maxSeq = seq;
      this._seqBoundsValid = true;
    } else if (from === this._committedCount && seq < PENDING_BASE) {
      if (seq < this._committedMin) this._committedMin = seq;
      if (seq > this._committedMax) this._committedMax = seq;
      this._committedCount = to;
      if (to === this.entryCount) {
        this._minSeq = this._committedMin;
        this._maxSeq = this._committedMax;
        this._seqBoundsValid = true;
      } else {
        this._seqBoundsValid = false;
      }
    } else {
      if (from < this._committedCount || seq < PENDING_BASE) {
        this._committedCount = -1;
        this._committedMin = Infinity;
        this._committedMax = 0;
      }
      this._seqBoundsValid = false;
    }
  }

  /**
   * Restamps every pending entry (`seq >= PENDING_BASE`) to `lsn`. Uses one contiguous
   * `Float64Array.fill` when committed entries precede pending ones (the normal single-writer
   * invariant), falling back to a single linear pass otherwise.
   */
  restampPending(lsn: number): void {
    const end = this.entryCount;
    const from = this._committedCount;
    if (from >= end) return;
    const seqs = this._seqs;
    if (from >= 0) {
      seqs.fill(lsn, from, end);
      if (lsn < this._committedMin) this._committedMin = lsn;
      if (lsn > this._committedMax) this._committedMax = lsn;
      this._committedCount = end;
      this._minSeq = this._committedMin;
      this._maxSeq = this._committedMax;
      this._seqBoundsValid = true;
      return;
    }
    let min = Infinity;
    let max = 0;
    for (let i = 0; i < end; i++) {
      const cur = seqs[i] ?? 0;
      const next = cur >= PENDING_BASE ? lsn : cur;
      if (next !== cur) seqs[i] = next;
      if (next < min) min = next;
      if (next > max) max = next;
    }
    this._committedCount = end;
    this._committedMin = min;
    this._committedMax = max;
    this._minSeq = min;
    this._maxSeq = max;
    this._seqBoundsValid = true;
  }

  /** The key slot an entry belongs to. */
  keyOf(entry: number): number {
    return this._keyOf[entry] ?? 0;
  }

  /** Canonical hashes retained with immutable key bytes; popped entries retain their key slot. */
  keyHash(slot: number): number {
    return (this._hashes[slot] ?? 0) >>> 0;
  }
  keyBloomHash(slot: number): number {
    return (this._bloomHashes[slot] ?? 0) >>> 0;
  }

  /** Conservative pre-admission for distinct incoming key bytes, including resize overlap.
   * No arrays are allocated or changed; a freeze can make this estimate unnecessary. */
  /** The most this delta charges at once beyond its arrays now while it takes `keys` new keys,
   * `entries` new entries and `keyBytes` key bytes (`deltaAppendBytes`). */
  appendBytes(keys: number, entries: number, keyBytes: number, out?: DeltaOverlap): number {
    return deltaAppendBytes(
      this.keyCount,
      this._hashes.length,
      this._slots.length,
      this.entryCount,
      this._rowIds.length,
      this._arenaUsed,
      this._arena.length,
      keys,
      entries,
      keyBytes,
      out,
    );
  }

  appendKeyBytes(bytes: number): number {
    if (this._arenaUsed + bytes <= this._arena.length) return 0;
    let size = this._arena.length * 2;
    while (size < this._arenaUsed + bytes) size *= 2;
    return size;
  }

  #insertKey(
    key: Uint8Array,
    start: number,
    end: number,
    hash: number,
    bloomHash: number,
    ordered = false,
    compactLoad = false,
    emptySlot = -1,
  ): number {
    const index = this.keyCount;
    if (index >= this._hashes.length) this.#growKeys();
    let rehashed = false;
    if (
      compactLoad ? (index + 1) * 4 > this._slots.length * 3 : (index + 1) * 2 > this._slots.length
    ) {
      this.#rehash(this._slots.length * 2);
      rehashed = true;
    }
    const length = end - start;
    if (this._arenaUsed + length > this._arena.length) {
      let size = this._arena.length * 2;
      while (size < this._arenaUsed + length) size *= 2;
      const freed = this._arena.byteLength;
      this.#reserve(size);
      try {
        const grown = new Uint8Array(size);
        grown.set(this._arena.subarray(0, this._arenaUsed));
        this._arena = grown;
      } catch (error) {
        this.#free(size);
        throw error;
      }
      this.#free(freed);
    }
    if (ordered) this._lastPrefix = null;
    else if (this._ascendingKeys) {
      const prefix = orderPrefix(key, start, end);
      const prior =
        this._lastPrefix ??
        (index > 0
          ? orderPrefix(this._arena, this.keyStart(index - 1), this.keyEnd(index - 1))
          : 0);
      if (
        index > 0 &&
        (prior > prefix ||
          (prior === prefix &&
            compareBytes(
              this._arena,
              this.keyStart(index - 1),
              this.keyEnd(index - 1),
              key,
              start,
              end,
            ) > 0))
      )
        this._ascendingKeys = false;
      this._lastPrefix = prefix;
    }
    const arena = this._arena;
    const used = this._arenaUsed;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (length === 5) {
      arena[used] = key[start] as number;
      arena[used + 1] = key[start + 1] as number;
      arena[used + 2] = key[start + 2] as number;
      arena[used + 3] = key[start + 3] as number;
      arena[used + 4] = key[start + 4] as number;
    } else if (length === 9) {
      arena[used] = key[start] as number;
      arena[used + 1] = key[start + 1] as number;
      arena[used + 2] = key[start + 2] as number;
      arena[used + 3] = key[start + 3] as number;
      arena[used + 4] = key[start + 4] as number;
      arena[used + 5] = key[start + 5] as number;
      arena[used + 6] = key[start + 6] as number;
      arena[used + 7] = key[start + 7] as number;
      arena[used + 8] = key[start + 8] as number;
    } else {
      copyRange(arena, used, key, start, end);
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this._hashes[index] = hash;
    this._bloomHashes[index] = bloomHash;
    this._keyStart[index] = used;
    this._keyEnd[index] = used + length;
    this._head[index] = -1;
    this._arenaUsed = used + length;
    if (length > this._maxKeyBytes) this._maxKeyBytes = length;
    this.keyCount = index + 1;
    if (!rehashed && emptySlot >= 0) this._slots[emptySlot] = index + 1;
    else this.#place(index, hash);
    return index;
  }

  #place(index: number, hash: number): void {
    let slot = hash & this._mask;
    while ((this._slots[slot] ?? 0) !== 0) slot = (slot + 1) & this._mask;
    this._slots[slot] = index + 1;
  }

  #rehash(size: number): void {
    const bytes = size * 4,
      freed = this._slots.byteLength;
    this.#reserve(bytes);
    try {
      const grown = new Int32Array(size),
        mask = size - 1;
      for (let index = 0; index < this.keyCount; index++) {
        let slot = (this._hashes[index] ?? 0) & mask;
        while ((grown[slot] ?? 0) !== 0) slot = (slot + 1) & mask;
        grown[slot] = index + 1;
      }
      this._slots = grown;
      this._mask = mask;
    } catch (error) {
      this.#free(bytes);
      throw error;
    }
    this.#free(freed);
  }

  #growKeys(): void {
    this.#growKeysTo(this._hashes.length + 1);
  }

  #growKeysTo(needed: number): void {
    let size = Math.max(1, this._hashes.length) * 2;
    while (size < needed) size *= 2;
    const bytes = 5 * size * 4,
      freed = 5 * this._hashes.byteLength;
    this.#reserve(bytes);
    try {
      const grow = (array: Int32Array) => {
        const grown = new Int32Array(size);
        grown.set(array);
        return grown;
      };
      const hashes = grow(this._hashes),
        bloomHashes = grow(this._bloomHashes),
        starts = grow(this._keyStart),
        ends = grow(this._keyEnd),
        heads = grow(this._head);
      this._hashes = hashes;
      this._bloomHashes = bloomHashes;
      this._keyStart = starts;
      this._keyEnd = ends;
      this._head = heads;
    } catch (error) {
      this.#free(bytes);
      throw error;
    }
    this.#free(freed);
  }

  #growEntries(): void {
    this.#growEntriesTo(this._rowIds.length + 1);
  }

  #growEntriesTo(needed: number): void {
    let size = Math.max(1, this._rowIds.length) * 2;
    while (size < needed) size *= 2;
    const bytes = size * ENTRY_BYTES,
      freed = this._rowIds.length * ENTRY_BYTES;
    this.#reserve(bytes);
    try {
      const rowIds = new Float64Array(size);
      rowIds.set(this._rowIds);
      const seqs = new Float64Array(size);
      seqs.set(this._seqs);
      const tombstones = new Uint8Array(size);
      tombstones.set(this._tombstones);
      const next = new Int32Array(size);
      next.set(this._next);
      const keyOf = new Int32Array(size);
      keyOf.set(this._keyOf);
      this._rowIds = rowIds;
      this._seqs = seqs;
      this._tombstones = tombstones;
      this._next = next;
      this._keyOf = keyOf;
    } catch (error) {
      this.#free(bytes);
      throw error;
    }
    this.#free(freed);
  }

  /**
   * Entries in key-byte order and, per key, (row id, put before tombstone) order.
   * Proven ascending key slots need no permutation, comparison scan or order workspace.
   * Ordered chains are visited linearly; arbitrary chains use an in-place O(n log n) heapsort.
   * Large traversals share the worker task clock, and suspend only for a real task yield.
   * Scratch belongs to this traversal: another traversal can run while this one yields.
   * The caller keeps the input immutable until completion. `visit` borrows the key arena;
   * retaining it after completion requires retaining the delta's ownership too.
   */
  forEachSorted(
    bound: number,
    visit: DeltaVisitor,
    keep: KeepEntry | null = null,
    check: (() => void) | null = null,
    workspace: Charge = this._charge,
  ): MaybePromise<void> {
    const work = this.#sortedWork(bound, visit, keep, check, workspace);
    const resume = (): MaybePromise<void> => {
      const next = work.next();
      return next.done
        ? undefined
        : next.value.then(resume, (error: unknown) => {
            // A consumer drain may reject. Close the suspended generator so its workspace and
            // retained traversal ownership settle before the publication owner retries.
            work.return(undefined);
            throw error;
          });
    };
    return resume();
  }

  *#sortedWork(
    bound: number,
    visit: DeltaVisitor,
    keep: KeepEntry | null,
    check: (() => void) | null,
    workspace: Charge,
  ): Generator<Promise<void>, void, unknown> {
    if (this._releaseRequested) throw new RangeError("A released key delta cannot be traversed");
    this._activeTraversals++;
    let workspaceBytes = 0;
    try {
      yield* checkpoint(check);
      const arena = this._arena;
      const starts = this._keyStart;
      const ends = this._keyEnd;
      const compareSlots = (a: number, b: number) =>
        compareBytes(arena, starts[a] ?? 0, ends[a] ?? 0, arena, starts[b] ?? 0, ends[b] ?? 0);
      let keyCount = this.keyCount;
      let order: Int32Array | null = null;
      if (!this._ascendingKeys) {
        const orderBytes = keyCount * 4;
        this.#reserve(orderBytes, workspace);
        workspaceBytes += orderBytes;
        order = new Int32Array(keyCount);
        if (this._ordered !== null) {
          // Writes keep every entry in key order: read the slots off it, no sort.
          order = order.subarray(0, yield* this.#slotsInOrder(this._ordered, order, check));
        } else {
          for (let from = 0; from < keyCount; from += 128) {
            yield* checkpoint(check);
            for (let k = from; k < Math.min(from + 128, keyCount); k++) order[k] = k;
          }
          KeyDelta.sortedSlots += keyCount;
          // An index build's piece: sorted once, here. The scratch goes before anything is visited.
          const sortBytes = keySortBytes(keyCount);
          if (sortBytes === 0) yield* sortIndices(order, order.length, compareSlots, check);
          else {
            this.#reserve(sortBytes, workspace);
            workspaceBytes += sortBytes;
            const slices = sortKeySlotsInSlices(
              order,
              keySortScratch(keyCount),
              arena,
              starts,
              ends,
            );
            while (slices.next().done !== true) yield* checkpoint(check);
            this.#free(sortBytes, workspace);
            workspaceBytes -= sortBytes;
          }
        }
        // A key whose entries were all popped keeps its slot, but holds nothing to visit.
        keyCount = order.length;
      }
      const rowIds = this._rowIds;
      const seqs = this._seqs;
      const tombstones = this._tombstones;
      const next = this._next;
      const compareEntries = (a: number, b: number) =>
        (rowIds[a] ?? 0) - (rowIds[b] ?? 0) || (tombstones[a] ?? 0) - (tombstones[b] ?? 0);
      const singles: SingleEntries | null =
        visit.singles !== undefined
          ? {
              arena,
              starts,
              ends,
              heads: this._head,
              next,
              seqs,
              rowIds,
              tombstones,
              hashes: this._hashes,
              bloomHashes: this._bloomHashes,
              order,
            }
          : null;
      let scratch: Int32Array = NO_ENTRIES;
      // A 128-key work slice can contain many MiB of overflow payload. Drain by bytes for
      // wide keys; short-key batches retain their existing CPU path and exact output bytes.
      const keySlice =
        visit.flush !== undefined && this._maxKeyBytes > 2048
          ? Math.max(1, Math.min(128, Math.floor((256 * 1024) / (this._maxKeyBytes + 256))))
          : 128;
      // Entries walked since the last checkpoint, carried across keys: a slice of 128 keys of
      // 127 entries each (16,256 entries) otherwise ran between two checkpoints, as a per-key
      // count never reached the interval.
      let walked = 0;
      for (let slot = 0; slot < keyCount;) {
        yield* checkpoint(check);
        walked = 0;
        const limit = Math.min(slot + keySlice, keyCount);
        while (slot < limit) {
          slot = this.#emitSingles(order, slot, limit, bound, visit, keep, singles);
          if (visit.needsDrain?.() === true) {
            const drained = visit.flush?.();
            if (drained instanceof Promise) yield drained;
          }
          if (slot >= limit) break;
          const keySlot = order === null ? slot++ : (order[slot++] ?? 0);
          const start = starts[keySlot] ?? 0;
          const end = ends[keySlot] ?? 0;
          const head = this._head[keySlot] ?? -1;
          const second = head >= 0 ? (next[head] ?? -1) : -1;
          if (second >= 0 && (next[second] ?? -1) < 0) {
            const ok1 =
              (seqs[head] ?? 0) <= bound &&
              (keep === null || keep(rowIds[head] ?? 0, tombstones[head] === 1));
            const ok2 =
              (seqs[second] ?? 0) <= bound &&
              (keep === null || keep(rowIds[second] ?? 0, tombstones[second] === 1));
            if (ok1 || ok2) {
              const kh = this.keyHash(keySlot);
              const bh = this.keyBloomHash(keySlot);
              if (ok1 && ok2) {
                const firstFirst = compareEntries(head, second) <= 0;
                const e1 = firstFirst ? head : second;
                const e2 = firstFirst ? second : head;
                visit(arena, start, end, rowIds[e1] ?? 0, tombstones[e1] === 1, kh, bh, false);
                if (visit.needsDrain?.() === true) {
                  const drained = visit.flush?.();
                  if (drained instanceof Promise) yield drained;
                }
                visit(arena, start, end, rowIds[e2] ?? 0, tombstones[e2] === 1, kh, bh, false);
              } else {
                const e = ok1 ? head : second;
                visit(arena, start, end, rowIds[e] ?? 0, tombstones[e] === 1, kh, bh, false);
              }
              if (visit.needsDrain?.() === true) {
                const drained = visit.flush?.();
                if (drained instanceof Promise) yield drained;
              }
            }
            continue;
          }
          if (scratch.length === 0) {
            this.#reserve(16 * 4, workspace);
            workspaceBytes += 16 * 4;
            scratch = new Int32Array(16);
          }
          let count = 0;
          let forward = true;
          let reverse = true;
          for (let entry = head; entry >= 0; entry = next[entry] ?? -1) {
            if (++walked >= 128) {
              walked = 0;
              yield* checkpoint(check);
            }
            if ((seqs[entry] ?? 0) > bound) continue;
            const rowId = rowIds[entry] ?? 0;
            const tombstone = tombstones[entry] === 1;
            if (keep !== null && !keep(rowId, tombstone)) continue;
            if (count >= scratch.length) {
              const bytes = scratch.byteLength * 2;
              this.#reserve(bytes, workspace);
              workspaceBytes += bytes;
              const prior = scratch;
              const grown: Int32Array = new Int32Array(scratch.length * 2);
              grown.set(prior);
              scratch = grown;
              this.#free(prior.byteLength, workspace);
              workspaceBytes -= prior.byteLength;
            }
            if (count > 0) {
              const comparison = compareEntries(scratch[count - 1] ?? 0, entry);
              forward &&= comparison <= 0;
              reverse &&= comparison >= 0;
            }
            scratch[count++] = entry;
          }
          if (!forward && !reverse) yield* sortIndices(scratch, count, compareEntries, check);
          for (let from = 0; from < count; from += 128) {
            if (from > 0) yield* checkpoint(check);
            const sliceEnd = Math.min(from + 128, count);
            const kh = this.keyHash(keySlot);
            const bh = this.keyBloomHash(keySlot);
            if (visit.needsDrain === undefined) {
              emitEntries(
                scratch,
                from,
                sliceEnd,
                reverse,
                count,
                rowIds,
                tombstones,
                arena,
                start,
                end,
                kh,
                bh,
                visit,
              );
            } else {
              let at = reverse ? count - 1 - from : from;
              const step = reverse ? -1 : 1;
              for (let k = from; k < sliceEnd; k++, at += step) {
                const entry = scratch[at] ?? 0;
                visit(
                  arena,
                  start,
                  end,
                  rowIds[entry] ?? 0,
                  tombstones[entry] === 1,
                  kh,
                  bh,
                  false,
                );
                if (visit.needsDrain()) {
                  const drained = visit.flush?.();
                  if (drained instanceof Promise) yield drained;
                }
              }
            }
            if (from + 128 < count || visit.needsDrain?.() === true) {
              const drained = visit.flush?.();
              if (drained instanceof Promise) yield drained;
            }
          }
        }
        const drained = visit.flush?.();
        if (drained instanceof Promise) yield drained;
      }
    } finally {
      this.#free(workspaceBytes, workspace);
      this.#finishTraversal();
    }
  }

  /**
   * Writes the slot of every key that holds entries into `out`, in key order, and returns how
   * many: the maintained order's implicit prefix merged with its leaves, each run of one key's
   * entries once. Linear in the entries.
   */
  *#slotsInOrder(
    ordered: OrderedEntries,
    out: Int32Array,
    check: (() => void) | null,
  ): Generator<Promise<void>, number, unknown> {
    const keyOf = this._keyOf;
    const linear = ordered.linearCount;
    let prefix = 0,
      count = 0,
      last = -1,
      steps = 0;
    for (let leaf = 0; leaf < ordered.leafCount; leaf++) {
      yield* checkpoint(check);
      const { slab, from, to } = ordered.leafEntries(leaf);
      for (let at = from; at < to; at++) {
        const entry = slab[at] ?? 0;
        while (prefix < linear && this.#compareEntry(prefix, entry) < 0) {
          const slot = keyOf[prefix++] ?? 0;
          if (slot !== last) out[count++] = last = slot;
          if ((++steps & 1023) === 0) yield* checkpoint(check);
        }
        const slot = keyOf[entry] ?? 0;
        if (slot !== last) out[count++] = last = slot;
      }
    }
    while (prefix < linear) {
      const slot = keyOf[prefix++] ?? 0;
      if (slot !== last) out[count++] = last = slot;
      if ((++steps & 1023) === 0) yield* checkpoint(check);
    }
    return count;
  }

  /** Key slots sorted by a traversal because no order was kept for them, for tests. */
  static sortedSlots = 0;

  /** Re-read ownership after suspension; release may have been requested by another task. */
  #finishTraversal(): void {
    this._activeTraversals--;
    if (this._activeTraversals === 0 && this._releaseRequested) this.#releaseRetained();
  }

  /** Ordinary bounded loop: row emission stays outside the generator's suspension state. */
  #emitSingles(
    order: Int32Array | null,
    from: number,
    to: number,
    bound: number,
    visit: DeltaVisitor,
    keep: KeepEntry | null,
    singles: SingleEntries | null,
  ): number {
    if (singles !== null && visit.singles !== undefined)
      return visit.singles(singles, from, to, bound, keep);
    const arena = this._arena,
      starts = this._keyStart,
      ends = this._keyEnd,
      heads = this._head,
      next = this._next,
      seqs = this._seqs,
      rowIds = this._rowIds,
      tombstones = this._tombstones;
    for (let at = from; at < to; at++) {
      const slot = order === null ? at : (order[at] ?? 0),
        head = heads[slot] ?? -1;
      if (head < 0) continue;
      if ((next[head] ?? -1) >= 0) return at;
      if ((seqs[head] ?? 0) > bound) continue;
      const rowId = rowIds[head] ?? 0,
        tombstone = tombstones[head] === 1;
      if (keep === null || keep(rowId, tombstone))
        visit(
          arena,
          starts[slot] ?? 0,
          ends[slot] ?? 0,
          rowId,
          tombstone,
          this.keyHash(slot),
          this.keyBloomHash(slot),
          true,
        );
    }
    return to;
  }

  /**
   * The smallest and largest key this delta has ever held (key slots, cached until a key is
   * added; popped entries keep their keys, so the range may be wider: sound for skipping), or
   * null when it has no key or cannot fund the optional copies. A nonempty delta with no
   * funded range cannot be pruned. Frozen deltas compute their funded range once.
   * Returned bytes are borrowed until the next cache attempt or `releaseCharge`. Current
   * callers compare them synchronously; a caller retaining a range must own its copy.
   */
  keyRange(): { readonly min: Uint8Array; readonly max: Uint8Array } | null {
    if (this.keyCount === 0) return null;
    if (this._range !== null && this._rangeKeys === this.keyCount) return this._range;
    // Decline before walking keys when copies cannot fit. Otherwise repeated pressure would
    // turn this optional cache into a full key walk on every uniqueness check.
    const reserved = 2 * this._maxKeyBytes;
    try {
      this.#reserve(reserved);
    } catch (error) {
      if (!(error instanceof MemtableMemoryError)) throw error;
      const prior = this._rangeBytes;
      this._range = null;
      this._rangeKeys = 0;
      this._rangeBytes = 0;
      this.#free(prior);
      return null;
    }
    const arena = this._arena;
    const starts = this._keyStart;
    const ends = this._keyEnd;
    let min = 0;
    let max = 0;
    if (this._ascendingKeys) max = this.keyCount - 1;
    for (let slot = 1; !this._ascendingKeys && slot < this.keyCount; slot++) {
      const start = starts[slot] ?? 0;
      const end = ends[slot] ?? 0;
      if (compareBytes(arena, start, end, arena, starts[min] ?? 0, ends[min] ?? 0) < 0) min = slot;
      if (compareBytes(arena, start, end, arena, starts[max] ?? 0, ends[max] ?? 0) > 0) max = slot;
    }
    const minKey = this.keyBytes(min),
      maxKey = this.keyBytes(max);
    const bytes = minKey.byteLength + maxKey.byteLength;
    let range: { readonly min: Uint8Array; readonly max: Uint8Array };
    try {
      range = { min: new Uint8Array(minKey.byteLength), max: new Uint8Array(maxKey.byteLength) };
      range.min.set(minKey);
      range.max.set(maxKey);
    } catch (error) {
      this.#free(reserved);
      throw error;
    }
    const prior = this._rangeBytes;
    this._range = range;
    this._rangeKeys = this.keyCount;
    this._rangeBytes = bytes;
    this.#free(prior + reserved - bytes);
    return range;
  }

  /**
   * Whether any key ever inserted into this delta could lie in `[low, high]` (byte order).
   * Compares directly against the arena using cached slot indices, allocating zero memory and
   * charging no grant — safe to call outside a write step.
   */
  overlapsRange(low: Uint8Array, high: Uint8Array): boolean {
    const count = this.keyCount;
    if (count === 0) return false;
    if (this._range !== null && this._rangeKeys === count) {
      const { min, max } = this._range;
      return (
        compareBytes(max, 0, max.length, low, 0, low.length) >= 0 &&
        compareBytes(min, 0, min.length, high, 0, high.length) <= 0
      );
    }
    const arena = this._arena;
    const starts = this._keyStart;
    const ends = this._keyEnd;
    let min: number;
    let max: number;
    if (this._ascendingKeys) {
      min = 0;
      max = count - 1;
    } else {
      min = this._rangeSlots === 0 ? 0 : this._minSlot;
      max = this._rangeSlots === 0 ? 0 : this._maxSlot;
      for (let slot = Math.max(1, this._rangeSlots); slot < count; slot++) {
        const start = starts[slot] ?? 0;
        const end = ends[slot] ?? 0;
        if (compareBytes(arena, start, end, arena, starts[min] ?? 0, ends[min] ?? 0) < 0)
          min = slot;
        if (compareBytes(arena, start, end, arena, starts[max] ?? 0, ends[max] ?? 0) > 0)
          max = slot;
      }
      this._minSlot = min;
      this._maxSlot = max;
      this._rangeSlots = count;
    }
    return (
      compareBytes(arena, starts[max] ?? 0, ends[max] ?? 0, low, 0, low.length) >= 0 &&
      compareBytes(arena, starts[min] ?? 0, ends[min] ?? 0, high, 0, high.length) <= 0
    );
  }

  private _range: { readonly min: Uint8Array; readonly max: Uint8Array } | null = null;
  private _rangeKeys = 0;
  private _rangeBytes = 0;
  private _minSlot = 0;
  private _maxSlot = 0;
  private _rangeSlots = 0;

  /**
   * Key slots in key-byte order, each with its entries in (row id, put before tombstone) order,
   * keeping only entries with `seq ≤ bound`. Keys whose entries are all filtered out are skipped.
   */
  sorted(
    bound: number,
  ): Array<{ key: Uint8Array; entries: Array<{ rowId: number; tombstone: boolean }> }> {
    const arena = this._arena;
    const starts = this._keyStart;
    const ends = this._keyEnd;
    const compareSlots = (a: number, b: number) =>
      compareBytes(arena, starts[a] ?? 0, ends[a] ?? 0, arena, starts[b] ?? 0, ends[b] ?? 0);
    const order = new Int32Array(this.keyCount);
    let ascending = true;
    for (let k = 0; k < this.keyCount; k++) {
      order[k] = k;
      if (ascending && k > 0 && compareSlots(k - 1, k) > 0) ascending = false;
    }
    // Keys inserted in order (serial ids, time keys) need no sort.
    if (!ascending) order.sort(compareSlots);
    const out: Array<{ key: Uint8Array; entries: Array<{ rowId: number; tombstone: boolean }> }> =
      [];
    for (const keySlot of order) {
      const entries: Array<{ rowId: number; tombstone: boolean }> = [];
      for (let entry = this.head(keySlot); entry >= 0; entry = this.nextEntry(entry))
        if (this.seq(entry) <= bound)
          entries.push({ rowId: this.rowId(entry), tombstone: this.isTombstone(entry) });
      if (entries.length === 0) continue;
      entries.sort((a, b) => a.rowId - b.rowId || Number(a.tombstone) - Number(b.tombstone));
      // A view: a frozen delta's arena no longer changes (the run is encoded before release).
      out.push({ key: this.keyBytes(keySlot), entries });
    }
    return out;
  }
}

/** Emit one bounded chain batch; direction handles newest-first chains without sorting. */
function emitEntries(
  entries: Int32Array,
  from: number,
  to: number,
  reverse: boolean,
  count: number,
  rowIds: Float64Array,
  tombstones: Uint8Array,
  arena: Uint8Array,
  start: number,
  end: number,
  hash: number,
  bloomHash: number,
  visit: DeltaVisitor,
): void {
  let at = reverse ? count - 1 - from : from;
  const step = reverse ? -1 : 1;
  for (let k = from; k < to; k++, at += step) {
    const entry = entries[at] ?? 0;
    visit(arena, start, end, rowIds[entry] ?? 0, tombstones[entry] === 1, hash, bloomHash, false);
  }
}

/** A checkpoint never starts a clock; nested traversals spend the same worker task budget. */
function* checkpoint(check: (() => void) | null): Generator<Promise<void>, void, unknown> {
  check?.();
  if (taskClock.due()) {
    yield yieldTask();
    check?.();
  }
}

/** In-place heapsort, with no opaque native sort interval or auxiliary array. */
function* sortIndices(
  order: Int32Array,
  count: number,
  compare: (a: number, b: number) => number,
  check: (() => void) | null,
): Generator<Promise<void>, void, unknown> {
  let operations = 0;
  for (let start = count >>> 1, end = count; end > 1;) {
    if (start > 0) start--;
    else {
      end--;
      const first = order[0] ?? 0;
      order[0] = order[end] ?? 0;
      order[end] = first;
    }
    const value = order[start] ?? 0;
    let root = start;
    for (let child = root * 2 + 1; child < end; child = root * 2 + 1) {
      if ((operations++ & 127) === 0) yield* checkpoint(check);
      if (child + 1 < end && compare(order[child] ?? 0, order[child + 1] ?? 0) < 0) child++;
      if (compare(value, order[child] ?? 0) >= 0) break;
      order[root] = order[child] ?? 0;
      root = child;
    }
    order[root] = value;
    if ((operations++ & 127) === 0) yield* checkpoint(check);
  }
}
