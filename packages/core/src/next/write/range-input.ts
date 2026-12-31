/** One retained head per input, one reusable decoded block; never materialize a range. */
import { taskClock, yieldTask } from "../exec/pipeline.js";
import { type KeyRange, type MaybePromise } from "../access/key-index.js";
import type { SpaceReader } from "../access/space.js";
import type { RunRef } from "../format/manifest.js";
import type { ByteBudget } from "../access/space.js";
import { StoreCorruptionError } from "../storage/contract.js";
import { compareBytes } from "../vector/varlen.js";
import { need } from "./bytes.js";
import { ByteReader as KeyReader, valid } from "../format/bytes.js";
import { EXTENDED_KEY_BLOCK, readKeyPointer } from "../format/key-pointer.js";
import { OverflowKeys, overflowKeyBytes } from "./overflow-keys.js";
import type { KeyDelta } from "./key-hash.js";

export interface RangeInput {
  key(): Uint8Array;
  bytes(): Uint8Array;
  keyStart(): number;
  keyEnd(): number;
  rowId: number;
  tombstone: boolean;
  advance(): MaybePromise<boolean>;
  close(): void;
}
export { rangeSide } from "./range-bound.js";
import { rangeSide } from "./range-bound.js";
import { RangeDirectory } from "./range-directory.js";

/** Ownership of existing paid arrays, transferable once into an admitted iterator. */
export interface RetainedDeltaInput {
  readonly delta: KeyDelta;
  readonly release: () => void;
}

/** Version-aware position: writes may split leaves or grow arenas while a snapshot is pinned. */
export class DeltaRangeInput implements RangeInput {
  #position = -1;
  #version = -1;
  #started = false;
  #slot = -1;
  #entry = -1;
  #closed = false;
  #walked = 0;
  rowId = 0;
  tombstone = false;
  readonly #release: () => void;
  constructor(
    readonly delta: KeyDelta,
    readonly bound: number,
    readonly range: KeyRange,
    readonly direction: number,
    readonly signal?: { readonly aborted: boolean },
    retained?: RetainedDeltaInput,
  ) {
    if (retained && retained.delta !== delta)
      throw new TypeError("Retained index input names another delta");
    this.#release = retained?.release ?? delta.retain();
  }
  key(): Uint8Array {
    return this.delta.keyBytes(this.#slot);
  }
  bytes(): Uint8Array {
    return this.delta.keyArena();
  }
  keyStart(): number {
    return this.delta.keyStart(this.#slot);
  }
  keyEnd(): number {
    return this.delta.keyEnd(this.#slot);
  }
  advance(): MaybePromise<boolean> {
    if (this.#closed || this.signal?.aborted === true) return false;
    const d = this.delta,
      order = d.ordered();
    if (order === null) return false;
    if (!this.#started) {
      this.#position = order.first(this.direction);
      const boundary = this.direction > 0 ? this.range.lower : this.range.upper;
      if (boundary !== null) {
        // Seek by the range rule, including all composite keys sharing a bound prefix.
        const position = order.seek((e) => {
          const side = rangeSide(
            this.range,
            d.keyArena(),
            d.keyStart(d.keyOf(e)),
            d.keyEnd(d.keyOf(e)),
          );
          return this.direction > 0 ? (side < 0 ? -1 : 0) : side > 0 ? 0 : -1;
        });
        this.#position = this.direction > 0 ? position : order.step(position, -1);
      }
      this.#started = true;
    } else if (this.#version !== order.version) {
      const position = order.seek((e) => {
        const slot = d.keyOf(e),
          arena = d.keyArena();
        const cmp =
          compareBytes(
            arena,
            d.keyStart(slot),
            d.keyEnd(slot),
            arena,
            d.keyStart(this.#slot),
            d.keyEnd(this.#slot),
          ) ||
          d.rowId(e) - this.rowId ||
          Number(d.isTombstone(e)) - Number(this.tombstone) ||
          e - this.#entry;
        return this.direction > 0 && cmp === 0 ? -1 : cmp;
      });
      this.#position = this.direction > 0 ? position : order.step(position, -1);
    } else this.#position = order.step(this.#position, this.direction);
    this.#version = order.version;
    for (;;) {
      const entry = order.at(this.#position);
      if (entry < 0) return false;
      const slot = d.keyOf(entry),
        side = rangeSide(this.range, d.keyArena(), d.keyStart(slot), d.keyEnd(slot));
      if (side * this.direction > 0) return false;
      if (side === 0 && d.seq(entry) <= this.bound) {
        this.#entry = entry;
        this.#slot = slot;
        this.rowId = d.rowId(entry);
        this.tombstone = d.isTombstone(entry);
        return true;
      }
      this.#entry = entry;
      this.#slot = slot;
      this.rowId = d.rowId(entry);
      this.tombstone = d.isTombstone(entry);
      if ((++this.#walked & 127) === 0 && taskClock.due())
        return yieldTask().then(() => this.advance());
      this.#position = order.step(this.#position, this.direction);
    }
  }
  close(): void {
    this.#closed = true;
    this.#release();
  }
}

/** First N run blocks read by a cursor are admitted to the page cache (hot point/range/offset
 * lookups stay resident); longer sequential index scans fall back to one-pass pooled buffers. */
const CACHE_RUN_BLOCKS = 8;

const MAX_BLOCK_BYTES = 4096;
const NO_BYTES: Uint8Array = new Uint8Array(0);
const NO_VIEW: DataView = new DataView(new ArrayBuffer(0));

/**
 * Block buffers of closed cursors, for the next ones: a lookup of many keys opens a cursor for
 * each, and one buffer of this size takes longer to allocate than to fill. An open cursor's budget
 * pays for its buffer (`rangeRunBytes`); these few, 128 KiB at most, are nobody's.
 */
const spareBuffers: DataView[] = [];
const MAX_SPARE_BUFFERS = 32;

/** One decoded block and scalar navigation, independent of the number of blocks. */
export function rangeRunBytes(_ref: RunRef, _direction: number): number {
  void _direction;
  return MAX_BLOCK_BYTES + 512 + ((_ref.encoding ?? 1) === 2 ? overflowKeyBytes(_ref) : 0);
}
export class RunRangeInput implements RangeInput {
  readonly #directory: RangeDirectory;
  readonly #keys: OverflowKeys | null;
  #keyBytes: Uint8Array = NO_BYTES;
  #extended = false;
  pending = true;
  // A copy of the loaded block: the cache may drop it while the cursor waits.
  #bytes = NO_BYTES;
  #view = NO_VIEW;
  #walk: Generator<Promise<unknown> | true, void, unknown> | null = null;
  #block = 0;
  #blocksRead = 0;
  #ordinal = -1;
  #count = 0;
  #loadedBlock: number | null = null;
  #leadingSkip = 0;
  #fixedEntryBytes = 0;
  #closed = false;
  #stopped(): boolean {
    return this.#closed || this.signal.aborted;
  }
  #walked = 0;
  #keyStart = 0;
  #keyEnd = 0;
  rowId = 0;
  tombstone = false;
  constructor(
    readonly space: SpaceReader,
    readonly budget: ByteBudget,
    readonly ref: RunRef,
    readonly range: KeyRange,
    readonly direction: number,
    readonly limit: number,
    readonly signal: AbortSignal,
    /** A primary-key coverage witness (or a staged own-put run) proves distinct puts only. */
    readonly pure = false,
  ) {
    this.rowId = direction > 0 ? -Infinity : Infinity;
    this.#keys = (ref.encoding ?? 1) === 2 ? new OverflowKeys(ref, space, budget, signal) : null;
    this.#directory = new RangeDirectory(ref, space, budget, range, direction, signal, this.#keys);
  }
  open(): MaybePromise<void> {
    return this.#directory.open();
  }
  key(): Uint8Array {
    return this.#keyBytes.subarray(this.#keyStart, this.#keyEnd);
  }
  bytes(): Uint8Array {
    return this.pending ? (this.direction > 0 ? this.ref.minKey : this.ref.maxKey) : this.#keyBytes;
  }
  keyStart(): number {
    return this.pending ? 0 : this.#keyStart;
  }
  keyEnd(): number {
    return this.pending ? this.bytes().length : this.#keyEnd;
  }
  advance(): MaybePromise<boolean> {
    if (this.#closed) return false;
    this.#walk ??= this.#scan();
    return this.#step();
  }
  #waiting = false;
  readonly #step = (value?: unknown): MaybePromise<boolean> => {
    this.#waiting = false;
    const next = need(this.#walk).next(value);
    if (next.done) {
      this.#walk = null;
      return false;
    }
    if (next.value === true) return true;
    this.#waiting = true;
    return next.value.then(this.#step, (error: unknown) => {
      this.#waiting = false;
      this.#walk?.return();
      this.#walk = null;
      if (this.#closed) return false;
      this.close();
      throw error;
    });
  };
  *#scan(): Generator<Promise<unknown> | true, void, unknown> {
    while (!this.#stopped()) {
      const ref = this.#directory.current;
      if (ref === null) return;
      if (this.#loadedBlock !== this.#block) {
        const cached = this.space.peek(ref);
        if (cached !== null) this.#loaded(cached);
        else {
          const retain = this.#blocksRead++ < CACHE_RUN_BLOCKS;
          const lease = (yield this.space.read(
            [ref],
            retain
              ? { budget: this.budget, signal: this.signal }
              : { budget: this.budget, once: true, reuseBuffers: true, signal: this.signal },
          )) as import("../access/space.js").ReadLease;
          try {
            if (!this.#stopped()) this.#loaded(need(lease.bytes[0]));
          } finally {
            lease.release();
          }
        }
        if (this.#stopped()) return;
        this.#loadedBlock = this.#block;
      }
      if (this.#ordinal < 0 || this.#ordinal >= this.#count) {
        let ready = this.#directory.step();
        if (ready instanceof Promise) ready = (yield ready) as boolean;
        if (!ready || this.#stopped()) return;
        this.#block += this.direction;
        continue;
      }
      if ((++this.#walked & 127) === 0 && taskClock.due()) yield yieldTask();
      if (this.#stopped()) return;
      const bytes = this.#bytes,
        view = this.#view;
      const start = view.getUint16(2 + this.#ordinal * 2, true);
      const end =
        this.#ordinal + 1 < this.#count
          ? view.getUint16(2 + (this.#ordinal + 1) * 2, true)
          : bytes.length;
      valid(
        start >= 2 + this.#count * 2 && end <= bytes.length && end - start >= 8,
        "Invalid index entry bounds",
      );
      if (this.#extended) {
        const r = new KeyReader(bytes.subarray(start, end - 7));
        const pointer = readKeyPointer(r, ref.offset);
        r.end();
        valid(pointer.kind === "overflow", "Inline entry in overflow block");
        this.#keyBytes = (yield need(this.#keys).resolve(pointer)) as Uint8Array;
        if (this.#stopped()) return;
        this.#keyStart = 0;
        this.#keyEnd = this.#keyBytes.length;
      } else {
        let at = start,
          length = 0,
          scale = 1;
        for (;;) {
          const b = bytes[at++];
          if (b === undefined || at > end - 7)
            throw new StoreCorruptionError("Truncated key length");
          length += (b & 127) * scale;
          if (b < 128) break;
          scale *= 128;
          if (scale > 2 ** 28) throw new StoreCorruptionError("Invalid key length");
        }
        if (length > 2048 || at + length + 7 !== end)
          throw new StoreCorruptionError("Truncated index entry");
        this.#keyBytes = this.#bytes;
        this.#keyStart = at;
        this.#keyEnd = at + length;
      }
      this.rowId = view.getUint32(end - 7, true) + view.getUint16(end - 3, true) * 2 ** 32;
      valid((bytes[end - 1] ?? 0) <= 1, "Invalid index entry flags");
      this.tombstone = ((bytes[end - 1] ?? 0) & 1) !== 0;
      const side = rangeSide(this.range, this.#keyBytes, this.#keyStart, this.#keyEnd);
      if (side * this.direction > 0) return;
      if (side === 0 && (this.tombstone || this.rowId < this.limit)) yield true;
      this.#ordinal += this.direction;
    }
    return;
  }
  /** Consume the current block without keys or locators. Caller proves the run is wholly in
   * range and strictly before every other input. RunEncoder cancels equal (key,row) pairs;
   * the fixed suffix still decides tombstones and staged snapshot visibility per entry.
   * Leave the generator at the last consumed ordinal; advance resumes at its successor.
   */
  skipBlock(max: number): number {
    return this.#skipEntries(max, this.direction > 0 ? this.#count - 1 : 0);
  }
  /** Consumes the entries of the current block that come before `rival`'s (all, without one) and
   * within the range, up to `max` puts, and returns how many are puts. The current entry must be
   * one of them. As after `skipBlock`, advance resumes at the successor. */
  skipBefore(max: number, rival: RangeInput | null): number {
    const step = this.direction,
      end = step > 0 ? this.#count : -1;
    // Steps that double, then halve: a few entries cost a few comparisons.
    let last = this.#ordinal,
      width = 1;
    while ((last + width * step - end) * step < 0 && this.#before(last + width * step, rival)) {
      last += width * step;
      width *= 2;
    }
    for (; width >= 1; width = width >>> 1)
      if ((last + width * step - end) * step < 0 && this.#before(last + width * step, rival))
        last += width * step;
    return this.#skipEntries(max, last);
  }
  /** Whether the block's entry at `ordinal` is within the range and before `rival`'s entry. */
  #before(ordinal: number, rival: RangeInput | null): boolean {
    const view = this.#view,
      bytes = this.#bytes,
      end = ordinal + 1 < this.#count ? view.getUint16(4 + ordinal * 2, true) : bytes.length;
    let at = view.getUint16(2 + ordinal * 2, true);
    if (at < 2 + this.#count * 2 || end > bytes.length || end - at < 8)
      throw new StoreCorruptionError("Invalid index entry bounds");
    while ((bytes[at++] ?? 0) >= 128 && at < end - 7);
    if (rangeSide(this.range, bytes, at, end - 7) * this.direction > 0) return false;
    if (rival === null) return true;
    const row = view.getUint32(end - 7, true) + view.getUint16(end - 3, true) * 2 ** 32;
    return (
      (compareBytes(bytes, at, end - 7, rival.bytes(), rival.keyStart(), rival.keyEnd()) ||
        row - rival.rowId) *
        this.direction <
      0
    );
  }
  #skipEntries(max: number, end: number): number {
    if (this.#keys !== null) throw new TypeError("Overflow runs require exact key iteration");
    const bytes = this.#bytes,
      view = this.#view;
    let count = 0,
      last = this.#ordinal,
      visible = -1;
    if (this.pure && this.limit === Infinity) {
      count = Math.min(max, (end - this.#ordinal) * this.direction + 1);
      last = this.#ordinal + (count - 1) * this.direction;
      visible = last;
    } else
      for (
        let ordinal = this.#ordinal;
        (end - ordinal) * this.direction >= 0 && count < max;
        ordinal += this.direction
      ) {
        const start = view.getUint16(2 + ordinal * 2, true);
        const end =
          ordinal + 1 < this.#count ? view.getUint16(2 + (ordinal + 1) * 2, true) : bytes.length;
        if (start < 2 + this.#count * 2 || end > bytes.length || end - start < 8)
          throw new StoreCorruptionError("Invalid index entry bounds");
        last = ordinal;
        if (((bytes[end - 1] ?? 0) & 1) !== 0) continue;
        const row = view.getUint32(end - 7, true) + view.getUint16(end - 3, true) * 2 ** 32;
        if (row >= this.limit) continue;
        count++;
        visible = ordinal;
        this.rowId = row;
      }
    this.#ordinal = last;
    if (visible >= 0) {
      let at = view.getUint16(2 + visible * 2, true),
        length = 0,
        scale = 1;
      for (;;) {
        const b = bytes[at++] ?? 0;
        length += (b & 127) * scale;
        if (b < 128) break;
        scale *= 128;
        if (scale > 2 ** 28) throw new StoreCorruptionError("Invalid key length");
      }
      const end =
        visible + 1 < this.#count ? view.getUint16(2 + (visible + 1) * 2, true) : bytes.length;
      if (length > 2048 || at + length + 7 !== end)
        throw new StoreCorruptionError("Truncated index entry");
      this.#keyBytes = this.#bytes;
      this.#keyStart = at;
      this.#keyEnd = at + length;
      this.rowId = view.getUint32(end - 7, true) + view.getUint16(end - 3, true) * 2 ** 32;
      this.tombstone = false;
    }
    return count;
  }
  /** Seek over certified fixed-width put pages: from the first block before the entry generator
   * exists, or past a loaded block that skipBlock consumed to its end. Directory lengths are
   * checksummed metadata; no skipped block or key is materialized.
   */
  skipPages(max: number, entryBytes: number): MaybePromise<number> {
    const work = this.#skipPages(max, entryBytes);
    const step = (value?: unknown): MaybePromise<number> => {
      const next = work.next(value);
      return next.done ? next.value : next.value.then(step);
    };
    return step();
  }
  *#skipPages(max: number, entryBytes: number): Generator<Promise<unknown>, number, unknown> {
    this.#fixedEntryBytes = entryBytes;
    let skipped = 0;
    if (this.#loadedBlock !== null) {
      const last = this.direction > 0 ? this.#count - 1 : 0;
      if (this.#waiting || this.#ordinal !== last)
        throw new TypeError("Only a consumed block can be left by directory lengths");
      // The suspended entry frame would step the directory again: the next advance starts a
      // fresh one at the block this seek lands on.
      this.#walk?.return();
      this.#walk = null;
      let ready = this.#directory.step();
      if (ready instanceof Promise) ready = (yield ready) as boolean;
      if (!ready) return 0;
      this.#block += this.direction;
    }
    while (!this.#stopped() && skipped < max) {
      const fast = this.#directory.skipFixedPages(max - skipped, entryBytes);
      if (fast !== null) {
        skipped += fast.skipped;
        this.#block += fast.blocks * this.direction;
        if (fast.leadingSkip > 0) {
          this.#leadingSkip = fast.leadingSkip;
          break;
        }
        if (this.#directory.current === null) break;
        if (skipped < max && taskClock.due()) yield yieldTask();
        continue;
      }
      const ref = this.#directory.current;
      if (ref === null) break;
      const count = (ref.length - 2) / entryBytes;
      if (!Number.isSafeInteger(count) || count < 1)
        throw new StoreCorruptionError("Invalid fixed-width index block length");
      const n = Math.min(count, max - skipped);
      skipped += n;
      if (n < count) {
        this.#leadingSkip = n;
        break;
      }
      let ready = this.#directory.step();
      if (ready instanceof Promise) ready = (yield ready) as boolean;
      if (!ready) break;
      this.#block += this.direction;
      if (taskClock.due()) yield yieldTask();
    }
    return skipped;
  }
  #loaded(bytes: Uint8Array): void {
    if (bytes.length > MAX_BLOCK_BYTES) throw new StoreCorruptionError("Oversized index block");
    if (this.#view === NO_VIEW)
      this.#view = spareBuffers.pop() ?? new DataView(new Uint8Array(MAX_BLOCK_BYTES).buffer);
    this.#bytes = new Uint8Array(this.#view.buffer, 0, bytes.length);
    this.#bytes.set(bytes);
    const stored = bytes.length < 2 ? 0 : this.#view.getUint16(0, true);
    this.#extended = (stored & EXTENDED_KEY_BLOCK) !== 0;
    if (this.#extended && this.#keys === null)
      throw new StoreCorruptionError("Overflow block in inline run");
    this.#count = stored & ~EXTENDED_KEY_BLOCK;
    if (bytes.length < 2 || this.#count * 2 + 2 > bytes.length)
      throw new StoreCorruptionError("Invalid index block entry count");
    if (this.#fixedEntryBytes > 0 && this.#count !== (bytes.length - 2) / this.#fixedEntryBytes)
      throw new StoreCorruptionError("Invalid fixed-width index block count");
    const skip = this.#leadingSkip;
    this.#leadingSkip = 0;
    if (
      !this.#extended &&
      skip === 0 &&
      this.#block === 0 &&
      this.#count > 4 &&
      (this.direction > 0 ? this.range.lower !== null : this.range.upper !== null)
    ) {
      const seek = this.#binarySeek();
      if (seek >= -1) {
        this.#ordinal = seek;
        return;
      }
    }
    this.#ordinal = (this.direction > 0 ? 0 : this.#count - 1) + skip * this.direction;
  }
  /** Binary-searches the sorted inline block for the first entry not strictly before the bound.
   * Returns -2 if any probed entry appears corrupt so `#scan` validates linearly and throws. */
  #binarySeek(): number {
    const bytes = this.#bytes,
      view = this.#view,
      count = this.#count,
      minStart = 2 + count * 2,
      forward = this.direction > 0;
    let lo = 0,
      hi = count;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const start = view.getUint16(2 + mid * 2, true);
      const end = mid + 1 < count ? view.getUint16(2 + (mid + 1) * 2, true) : bytes.length;
      if (start < minStart || end > bytes.length || end - start < 8) return -2;
      let at = start,
        length = 0,
        scale = 1;
      for (;;) {
        const b = bytes[at++];
        if (b === undefined || at > end - 7) return -2;
        length += (b & 127) * scale;
        if (b < 128) break;
        scale *= 128;
        if (scale > 2 ** 28) return -2;
      }
      if (length > 2048 || at + length + 7 !== end) return -2;
      const side = rangeSide(this.range, bytes, at, at + length);
      if (forward ? side < 0 : side <= 0) lo = mid + 1;
      else hi = mid;
    }
    return forward ? lo : lo - 1;
  }
  close(): void {
    this.#closed = true;
    this.#keys?.close();
    this.#bytes = this.#keyBytes = NO_BYTES;
    if (this.#view !== NO_VIEW && spareBuffers.length < MAX_SPARE_BUFFERS)
      spareBuffers.push(this.#view);
    this.#view = NO_VIEW;
    // Resume an in-flight read so its finally releases the lease. Otherwise discard the
    // suspended entry frame now, before the caller returns its workspace credit.
    if (!this.#waiting) {
      this.#walk?.return();
      this.#walk = null;
    }
  }
}
