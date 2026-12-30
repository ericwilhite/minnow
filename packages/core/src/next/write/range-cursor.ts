/** Lazy, charged (key,rowId) merge under one captured snapshot bound. */
import { sharedError } from "../errors.js";
import { ownedController, ownedSignal } from "../signals.js";
import {
  IndexCorruptionError,
  type IndexCursor,
  type IndexRangeOpen,
  type KeyRange,
  type MaybePromise,
} from "../access/key-index.js";
import { taskClock, yieldTask } from "../exec/pipeline.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { RunRef } from "../format/manifest.js";
import { HolderChainInvariantError, type Grant } from "../memory/governor.js";
import { MAX_LSN, MAX_STATEMENTS, PENDING_BASE } from "../access/snapshot.js";
import { MinimumBudget } from "../memory/working-set.js";
import type { PlannedRange } from "./range-plan.js";
import type { ByteBudget } from "../access/space.js";
import { MAX_BLOB_BYTES } from "../access/space.js";
import { equalityKeyEnd } from "../keys/key-encoding.js";
import { compareBytes } from "../vector/varlen.js";
import { rangeSide } from "./range-bound.js";
import { runOutsideRange } from "./run-bounds.js";
import { runKeyBytes } from "./overflow-keys.js";
import { need } from "./bytes.js";
import type { KeyDelta } from "./key-hash.js";
import {
  DeltaRangeInput,
  RunRangeInput,
  rangeRunBytes,
  type RangeInput,
  type RetainedDeltaInput,
} from "./range-input.js";
import type { ViewIndex } from "./view.js";
import type { PhysicalKind } from "../types.js";

const EMPTY = new Uint8Array(0);
const cursorClosed = sharedError(() => new Error("Index cursor closed"));
/** Equality-key payload bytes of the fixed-width kinds; every other kind varies per value. */
const FIXED_PAYLOAD: Partial<Record<PhysicalKind, number>> = {
  bool: 1,
  int32: 4,
  date: 4,
  int64: 8,
  time: 8,
  timestamp: 8,
  float64: 8,
  float32: 8,
  uuid: 16,
  interval: 16,
};
/** Group `continues: true` pieces into sequential chains and filter/order each chain for `direction`. */
function continuationChains(
  runs: readonly RunRef[] | undefined,
  range: KeyRange,
  direction: number,
): RunRef[][] {
  if (runs === undefined || runs.length === 0) return [];
  const chains: RunRef[][] = [];
  for (const run of runs) {
    if (run.continues === true && chains.length > 0) need(chains[chains.length - 1]).push(run);
    else chains.push([run]);
  }
  const active: RunRef[][] = [];
  for (const chain of chains) {
    const filtered: RunRef[] = [];
    for (const run of chain) if (!runOutsideRange(run, range)) filtered.push(run);
    if (filtered.length === 0) continue;
    if (direction < 0) filtered.reverse();
    active.push(filtered);
  }
  return active;
}

function chainRunBytes(runs: readonly RunRef[], direction: number): number {
  let max = 0;
  for (const run of runs) max = Math.max(max, rangeRunBytes(run, direction));
  return max;
}

interface PendingRunChain {
  readonly runs: readonly RunRef[];
  at: number;
  readonly limit: number;
  readonly pure: boolean;
}

/** Caller-owned, governor-charged scratch for capturing exact index key bytes during scans. */
export interface KeyCapture {
  readonly bytes: Uint8Array;
  readonly offsets: Int32Array;
  pos: number;
  readonly maxKeyBytes: number;
}

export class StreamingRangeCursor implements IndexCursor {
  #abort: AbortController | null = null;
  readonly #unwatch: () => void;
  readonly #direction: number;
  #closed = false;
  #busy = false;
  #stopped(): boolean {
    return this.#closed;
  }
  #grant: ByteBudget | null = null;
  #ownedGrant: Grant | null = null;
  #account: MinimumBudget | null = null;
  #unlink: (() => void) | null = null;
  #prepared: RetainedDeltaInput | null = null;
  #inputs: RangeInput[] = [];
  #chains = new Map<RunRangeInput, PendingRunChain>();
  #heap: RangeInput[] = [];
  #size = 0;
  #pair = EMPTY;
  #previous = EMPTY;
  #previousLength = -1;
  #previousRow = -1;
  /** Entries still to give, when only the first ones are wanted (`FirstEntries`). */
  #left: number;
  /** Bytes of the last entry's key that one tying with it starts with; −1 until it is known. */
  #tiedBytes = -1;
  constructor(
    readonly index: ViewIndex,
    readonly range: KeyRange,
    direction: "asc" | "desc",
    readonly admitted?: { plan: PlannedRange } & IndexRangeOpen,
  ) {
    this.#left = admitted?.first?.rows ?? Infinity;
    this.#direction = direction === "asc" ? 1 : -1;
    this.#unwatch = index.table.snapshot.watchCursor(this);
    if (admitted !== undefined) {
      const cancel = () => {
        this.#abort?.abort(admitted.signal.reason);
        this.close();
      };
      ownedSignal(admitted.signal).addEventListener("abort", cancel, { once: true });
      this.#unlink = () => ownedSignal(admitted.signal).removeEventListener("abort", cancel);
      if (admitted.signal.aborted) cancel();
    }
    // Transfer only after every throwing constructor step. A failed open leaves
    // the prepared input with its plan, which still owns cancellation/cleanup.
    const resident = admitted?.plan.resident;
    if (resident && !this.#closed) {
      this.#prepared = resident.input;
      resident.input = null;
    }
  }

  /** Enumeration is synchronous: capture paid inputs before the first metadata read can publish. */
  #layers(
    visit: (
      delta: KeyDelta | null,
      runs: readonly RunRef[] | null,
      limit: number,
      pure: boolean,
    ) => void,
  ): void {
    const captured = this.#prepared;
    if (captured !== null) {
      visit(captured.delta, null, Infinity, false);
      return;
    }
    const id = this.index.def.id,
      table = this.index.table;
    const primary = this.index.def.role === "primary";
    const stored = (run: RunRef, limit: number, pure = false) => {
      if (runOutsideRange(run, this.range)) return;
      visit(null, [run], limit, pure);
    };
    for (const memtable of table.tableView.memtables) {
      const published = memtable.published;
      if (published !== null && memtable.deltasDropped) {
        for (const chain of continuationChains(published.runs.get(id), this.range, this.#direction))
          visit(null, chain, Infinity, false);
      } else {
        const delta = memtable.deltas.get(id);
        if (delta !== undefined && delta.entryCount > 0) visit(delta, null, Infinity, false);
      }
      const limit = memtable.visibleRowIdEnd(table.snapshot.bound);
      if (limit > memtable.firstRowId) {
        for (const chain of continuationChains(
          memtable.staged?.runs.get(id),
          this.range,
          this.#direction,
        ))
          visit(null, chain, limit, primary);
      }
    }
    // Every stored live row has a primary-key put. Equality leaves no capacity for dead puts,
    // tombstones or duplicate entries. Newer deletions still live in competing inputs, so the
    // disjointness proof below remains mandatory. Secondary indexes can omit nulls: no witness.
    const runs = table.tableView.runs.get(id) ?? [];
    const pure =
      primary &&
      runs.reduce((n, run) => n + run.entryCount, 0) === table.tableView.groups.liveRowCount;
    for (const run of runs) stored(run, Infinity, pure);
  }
  #sizes(): { resident: number; minimum: number; keyBytes: number } {
    if (this.admitted !== undefined) return this.admitted.plan.sizes;
    let resident = 1024,
      io = 0,
      keyBytes = 2048;
    this.#layers((delta, runs) => {
      resident += 512; // source, two reference-array slots and heap head
      if (delta !== null) keyBytes = Math.max(keyBytes, delta.maxKeyBytes);
      if (runs !== null) {
        resident += chainRunBytes(runs, this.#direction);
        for (const run of runs) keyBytes = Math.max(keyBytes, runKeyBytes(run));
        // Fixed credit for one verified directory blob and one one-pass block. Parsed
        // navigation belongs to the governed cache, not this non-spillable admission.
        io = MAX_BLOB_BYTES;
      }
    });
    resident += keyBytes * 2;
    return {
      resident,
      minimum: resident + (io === 0 ? 0 : io * 2 + 128 * 1024),
      keyBytes,
    };
  }
  /** Lazily allocates the internal abort controller only when an async/run input needs its signal. */
  #abortSignal(): AbortSignal {
    if (this.#abort === null) {
      const controller = ownedController();
      this.#abort = controller;
      if (this.#closed) {
        controller.abort(
          this.admitted?.signal.aborted === true ? this.admitted.signal.reason : cursorClosed(),
        );
      }
    }
    return this.#abort.signal;
  }

  /** Closes an exhausted run piece and opens the next continuation piece in its chain, if any. */
  #advanceChain(done: RunRangeInput): RunRangeInput | null {
    done.close();
    const chain = this.#chains.get(done);
    if (chain === undefined) return null;
    this.#chains.delete(done);
    if (this.#stopped() || chain.at >= chain.runs.length) return null;
    const next = new RunRangeInput(
      this.index.table.snapshot.shared.space,
      need(this.#grant),
      need(chain.runs[chain.at++]),
      this.range,
      this.#direction,
      chain.limit,
      this.#abortSignal(),
      chain.pure,
    );
    const slot = this.#inputs.indexOf(done);
    if (slot >= 0) this.#inputs[slot] = next;
    else this.#inputs.push(next);
    if (chain.at < chain.runs.length) this.#chains.set(next, chain);
    return next;
  }
  *#open(): Generator<Promise<unknown>, void, unknown> {
    const shared = this.index.table.snapshot.shared;
    const guard = retryGuard("write index range open");
    for (;;) {
      const sizes = this.#sizes(),
        options = { label: "write index range", minimumBytes: sizes.minimum, spillable: false };
      // Progress: a retry sizes a larger minimum.
      guard.round(sizes.minimum);
      let grant: ByteBudget;
      if (this.admitted !== undefined) {
        this.#account = new MinimumBudget(this.admitted.budget, sizes.minimum);
        grant = this.#account;
      } else {
        let owned = shared.governor.tryAdmit(options);
        // A read snapshot's cursor never queues (GOVERNOR-WAIT-POLICY: readers are not holders,
        // and a cursor cannot see its caller's grants, so no check inside it could rule out
        // hold-and-wait). A caller funds it atomically with its own admission (`planRange` or
        // `prepareResidentRange`, then `open`), as the ordered scan does; unfunded, it takes only
        // credit granted at once and otherwise raises before anything queues. A statement view
        // (bound above every LSN) waits as holder growth in the writer chain: inside a write
        // statement the writer holds its floors and the statement its rows, so the wait carries
        // what its statement keeps (`SnapshotImpl.holdings`): it is bounded beside it, and a
        // request queued behind it counts it (memory/README.md "Holder inventory").
        const snapshot = this.index.table.snapshot;
        if (owned === null && snapshot.bound <= MAX_LSN)
          throw new HolderChainInvariantError(
            options.label,
            "would wait from a read snapshot; fund the cursor with the caller's admission",
          );
        if (owned === null && snapshot.holdings === null)
          throw new HolderChainInvariantError(
            options.label,
            "would wait from a statement-bound view that names no holdings",
          );
        owned ??= (yield shared.governor.admit({
          ...options,
          holdsCredit: shared.holderChain,
          ...(snapshot.holdings === null ? {} : { holdings: snapshot.holdings }),
          signal: this.#abortSignal(),
        })) as Grant;
        this.#ownedGrant = owned;
        grant = owned;
      }
      this.#grant = grant;
      if (this.#stopped()) return;
      // Staging may have published during admission: recompute only if we may have suspended.
      const current = this.admitted !== undefined ? sizes : this.#sizes();
      if (this.#ownedGrant !== null && current.minimum > this.#ownedGrant.held) {
        this.#ownedGrant.close();
        this.#ownedGrant = null;
        this.#grant = null;
        continue;
      }
      if (!grant.allocate(current.resident))
        throw new TypeError("Admitted cursor scratch did not fit");
      this.#pair = new Uint8Array(current.keyBytes);
      this.#previous = new Uint8Array(current.keyBytes);
      const isStopped = (): boolean => this.#closed || this.admitted?.signal.aborted === true;
      const deltaSignal: { readonly aborted: boolean } = {
        get aborted() {
          return isStopped();
        },
      };
      this.#layers((delta, runs, limit, pure) => {
        if (this.#prepared !== null) {
          this.#inputs.push(
            new DeltaRangeInput(
              this.#prepared.delta,
              this.index.table.snapshot.bound,
              this.range,
              this.#direction,
              deltaSignal,
              this.#prepared,
            ),
          );
        } else if (delta !== null) {
          this.#inputs.push(
            new DeltaRangeInput(
              delta,
              this.index.table.snapshot.bound,
              this.range,
              this.#direction,
              deltaSignal,
            ),
          );
        } else {
          const chain = need(runs);
          const input = new RunRangeInput(
            shared.space,
            grant,
            need(chain[0]),
            this.range,
            this.#direction,
            limit,
            this.#abortSignal(),
            pure,
          );
          this.#inputs.push(input);
          if (chain.length > 1) this.#chains.set(input, { runs: chain, at: 1, limit, pure });
        }
      });
      this.#prepared = null; // The ordinary cursor input list now owns the transferred lease.
      this.#heap = new Array<RangeInput>(this.#inputs.length);
      for (const input of this.#inputs) {
        if (this.#stopped()) return;
        if (taskClock.due()) yield yieldTask();
        if (this.#stopped()) return;
        if (input instanceof RunRangeInput) {
          this.#push(input);
          continue;
        }
        let ready = input.advance();
        if (ready instanceof Promise) ready = (yield ready) as boolean;
        if (this.#stopped()) return;
        if (ready) this.#push(input);
      }
      return;
    }
  }
  /** Whether `a` comes before `b` (negative), after it, or names the same entry (0). */
  #order(a: RangeInput, b: RangeInput): number {
    // Prefix summaries cannot order an unresolved descending maximum against a full head.
    // Resolve all pending overflow inputs first; their one head/input is already admitted.
    const left = a instanceof RunRangeInput && a.pending && (a.ref.encoding ?? 1) === 2;
    const right = b instanceof RunRangeInput && b.pending && (b.ref.encoding ?? 1) === 2;
    if (left !== right) return left ? -1 : 1;
    return (
      (compareBytes(a.bytes(), a.keyStart(), a.keyEnd(), b.bytes(), b.keyStart(), b.keyEnd()) ||
        a.rowId - b.rowId) * this.#direction
    );
  }
  #less(a: RangeInput, b: RangeInput): boolean {
    return this.#order(a, b) < 0;
  }

  #push(input: RangeInput): void {
    let k = this.#size++;
    while (k > 0) {
      const parent = (k - 1) >>> 1,
        above = need(this.#heap[parent]);
      if (!this.#less(input, above)) break;
      this.#heap[k] = above;
      k = parent;
    }
    this.#heap[k] = input;
  }
  #pop(): RangeInput {
    const head = need(this.#heap[0]);
    this.#size--;
    if (this.#size > 0) this.#sink(need(this.#heap[this.#size]));
    return head;
  }
  /** Puts `last` where it belongs in a heap whose first place is free. */
  #sink(last: RangeInput): void {
    let k = 0;
    while (k * 2 + 1 < this.#size) {
      let child = k * 2 + 1;
      if (
        child + 1 < this.#size &&
        this.#less(need(this.#heap[child + 1]), need(this.#heap[child]))
      )
        child++;
      if (!this.#less(need(this.#heap[child]), last)) break;
      this.#heap[k] = need(this.#heap[child]);
      k = child;
    }
    this.#heap[k] = last;
  }
  /** The input that comes next once the first one's entries reach it, or null without one. */
  #rival(): RangeInput | null {
    if (this.#size < 2) return null;
    const left = need(this.#heap[1]);
    if (this.#size === 2) return left;
    const right = need(this.#heap[2]);
    return this.#less(right, left) ? right : left;
  }
  /** Upper bound on encoded key byte length for this cursor's admitted plan (available before open). */
  get keyCapacity(): number {
    return this.admitted?.plan.sizes.keyBytes ?? this.#pair.length;
  }
  next(out: Float64Array): MaybePromise<number> {
    return this.#consume(out.length, out, null);
  }
  /** Internal bounded scan capturing exact index key bytes alongside row locators. */
  nextWithKeys(out: Float64Array, keys: KeyCapture): MaybePromise<number> {
    keys.pos = 0;
    keys.offsets[0] = 0;
    return this.#consume(out.length, out, keys);
  }
  skip(count: number): MaybePromise<number> {
    if (!Number.isSafeInteger(count) || count < 0)
      throw new RangeError("Index cursor skip count must be a nonnegative safe integer");
    return this.#consume(count, null, null);
  }
  #consume(limit: number, out: Float64Array | null, keys: KeyCapture | null): MaybePromise<number> {
    this.index.table.snapshot.checkRead();
    this.admitted?.signal.throwIfAborted();
    if (this.#closed || limit === 0) return 0;
    if (this.#left === 0 && this.#tied === 0) {
      this.close();
      return 0;
    }
    if (this.#busy) throw new TypeError("Only one outstanding index cursor call is allowed");
    this.#busy = true;
    const work = this.#fill(limit, out, keys);
    const resume = (value?: unknown): MaybePromise<number> => {
      try {
        const result = work.next(value);
        if (!result.done) return result.value.then(resume, fail);
        this.admitted?.signal.throwIfAborted();
        this.#busy = false;
        if (this.#stopped()) this.#dispose();
        return result.value;
      } catch (error) {
        return fail(error);
      }
    };
    const fail = (error: unknown): number => {
      this.#busy = false;
      // End the suspended frame as well: a rejected call must not retain the caller's out.
      try {
        work.return(0);
      } finally {
        this.close();
      }
      if (this.#abort?.signal.aborted === true && error === cursorClosed()) return 0;
      throw error;
    };
    return resume();
  }
  /** A whole run can be drained only before every other head, with both bounds in range.
   * Pending runs expose conservative fence keys; delta heads already enforce the pinned bound.
   * Recheck each block after any yield: no borrowed key or mutable delta range is retained.
   */
  #disjoint(head: RunRangeInput): boolean {
    if (
      (head.ref.encoding ?? 1) === 2 ||
      rangeSide(this.range, head.ref.minKey) !== 0 ||
      rangeSide(this.range, head.ref.maxKey) !== 0
    )
      return false;
    const end = this.#direction > 0 ? head.ref.maxKey : head.ref.minKey;
    for (let k = 1; k < this.#size; k++) {
      const other = need(this.#heap[k]);
      if (
        compareBytes(end, 0, end.length, other.bytes(), other.keyStart(), other.keyEnd()) *
          this.#direction >=
        0
      )
        return false;
    }
    return true;
  }
  #entryBytes = -1;
  /** Bytes per run entry when every key has one width, else 0. A non-null equality component
   * is a 0x01 header plus a fixed payload (keys/key-encoding.ts). An entry is a u16 offset,
   * the varint key length, the key, six row-id bytes and one flag, so a verified directory's
   * block length is 2 + entryBytes * n, including the u16 count.
   */
  #fixedEntryBytes(): number {
    if (this.#entryBytes >= 0) return this.#entryBytes;
    let key = 0;
    for (const id of this.index.def.columnIds) {
      const column = this.index.table.def.columns.find((c) => c.id === id);
      const payload = column === undefined || column.nullable ? 0 : FIXED_PAYLOAD[column.type.kind];
      if (payload === undefined || payload === 0) return (this.#entryBytes = 0);
      key += 1 + payload;
    }
    return (this.#entryBytes = key === 0 ? 0 : 2 + (key < 128 ? 1 : 2) + key + 7);
  }
  /** The first key columns in which an entry past the wanted ones must equal the last of them. */
  get #tied(): number {
    return this.admitted?.first?.tied ?? 0;
  }
  /**
   * Whether the entry with the key at `bytes[start … start + length)` still belongs to the first
   * ones, after the last one given (`#previous`).
   */
  #wanted(bytes: Uint8Array, start: number, length: number): boolean {
    if (this.#left > 0) {
      this.#left--;
      return true;
    }
    if (this.#tied === 0) return false;
    if (this.#tiedBytes < 0) {
      const { def, table } = this.index;
      const types = def.columnIds.slice(0, this.#tied).map((id) => need(table.column(id)).type);
      this.#tiedBytes = equalityKeyEnd(this.#previous.subarray(0, this.#previousLength), types);
      if (this.#tiedBytes < 0) throw new IndexCorruptionError("An index entry has no whole key");
    }
    return (
      length >= this.#tiedBytes &&
      compareBytes(bytes, start, start + this.#tiedBytes, this.#previous, 0, this.#tiedBytes) === 0
    );
  }
  /** Whether whole blocks or runs of the first input may be skipped (`#skipAhead`). */
  #maySkipAhead(): boolean {
    if (this.#left !== Infinity) return false;
    // A current-write-prefix view (Statement.readOwn, checks) sees the statement's own puts
    // before Statement.end checks uniqueness, so a staged run may hold a duplicate key. Only
    // the ordinary merge reports it; counts would step over it.
    if (this.index.def.unique && this.index.table.snapshot.bound >= PENDING_BASE + MAX_STATEMENTS)
      return false;
    const head = need(this.#heap[0]);
    return head instanceof RunRangeInput && head.pure && this.#disjoint(head);
  }
  /** Skip-only work is outside next's hot visibility loop. -1 means ordinary resolution. */
  *#skipAhead(limit: number): Generator<Promise<unknown>, number, unknown> {
    const head = need(this.#heap[0]);
    if (!(head instanceof RunRangeInput)) return -1;
    if (head.pending) {
      if (head.limit !== Infinity) return -1;
      if (head.ref.entryCount <= limit) {
        this.#pop();
        this.#previousLength = -1;
        const next = this.#advanceChain(head);
        if (next !== null) this.#push(next);
        return head.ref.entryCount;
      }
      const entryBytes = this.#fixedEntryBytes();
      if (entryBytes === 0) return -1;
      this.#pop();
      const opened = head.open();
      if (opened instanceof Promise) yield opened;
      if (this.#stopped()) return 0;
      let skipped = head.skipPages(limit, entryBytes);
      if (skipped instanceof Promise) skipped = (yield skipped) as number;
      if (this.#stopped()) return skipped;
      this.#previousLength = -1;
      let ready = head.advance();
      if (ready instanceof Promise) ready = (yield ready) as boolean;
      if (this.#stopped()) return skipped;
      head.pending = false;
      if (ready) this.#push(head);
      else {
        const next = this.#advanceChain(head);
        if (next !== null) this.#push(next);
      }
      return skipped;
    }
    let skipped = head.skipBlock(limit);
    if (skipped > 0) {
      const key = head.bytes(),
        start = head.keyStart(),
        length = head.keyEnd() - start;
      if (this.index.def.unique)
        for (let i = 0; i < length; i++) this.#previous[i] = key[start + i] ?? 0;
      this.#previousLength = length;
      this.#previousRow = head.rowId;
    }
    this.#pop();
    // skipBlock stopped short only at the end of its block. Later whole blocks of an unbounded
    // pure run count by their directory lengths, as an initial seek does.
    const entryBytes = skipped < limit && head.limit === Infinity ? this.#fixedEntryBytes() : 0;
    if (entryBytes > 0) {
      let more = head.skipPages(limit - skipped, entryBytes);
      if (more instanceof Promise) more = (yield more) as number;
      if (this.#stopped()) return skipped + more;
      if (more > 0) this.#previousLength = -1;
      skipped += more;
    }
    let ready = head.advance();
    if (ready instanceof Promise) ready = (yield ready) as boolean;
    if (!this.#stopped()) {
      if (ready) this.#push(head);
      else {
        const next = this.#advanceChain(head);
        if (next !== null) this.#push(next);
      }
    }
    return skipped;
  }
  *#fill(
    limit: number,
    out: Float64Array | null,
    keys: KeyCapture | null,
  ): Generator<Promise<unknown>, number, unknown> {
    if (this.#grant === null) yield* this.#open();
    let count = 0,
      checked = 0;
    const unique = this.index.def.unique;
    const some = this.#left !== Infinity;
    // An entry of the first input that comes before the next input's is nobody else's: a run's
    // entries go out without the heap for as long as they do.
    let rival: RangeInput | null | undefined;
    let order = 0;
    while (!this.#stopped() && this.#size > 0 && count < limit) {
      if (keys !== null && count > 0 && keys.pos + keys.maxKeyBytes > keys.bytes.length) break;
      if ((checked++ & 63) === 0) {
        this.index.table.snapshot.checkRead();
        if (taskClock.due()) yield yieldTask();
        if (this.#stopped()) break;
      }
      if (out === null && this.#maySkipAhead()) {
        rival = undefined;
        const skipped = yield* this.#skipAhead(limit - count);
        if (skipped >= 0) {
          count += skipped;
          continue;
        }
      }
      const head = need(this.#heap[0]);
      if (head instanceof RunRangeInput && head.pending) {
        rival = undefined;
        this.#pop();
        const opened = head.open();
        if (opened instanceof Promise) yield opened;
        if (this.#stopped()) return count;
        let ready = head.advance();
        if (ready instanceof Promise) ready = (yield ready) as boolean;
        if (this.#stopped()) return count;
        head.pending = false;
        if (ready) this.#push(head);
        else {
          const next = this.#advanceChain(head);
          if (next !== null) this.#push(next);
        }
        continue;
      }
      if (rival === undefined) {
        rival = this.#rival();
        order = rival === null ? -1 : this.#order(head, rival);
      }
      if (order < 0 && head instanceof RunRangeInput) {
        const key = head.bytes(),
          start = head.keyStart(),
          length = head.keyEnd() - start,
          row = head.rowId,
          dead = head.tombstone;
        // Two live rows of a unique key are only seen one entry at a time.
        if (out === null && !unique && !some && (head.ref.encoding ?? 1) !== 2)
          count += head.skipBefore(limit - count, rival);
        else if (!dead) {
          if (unique) {
            if (
              this.#previousLength === length &&
              compareBytes(key, start, start + length, this.#previous, 0, length) === 0 &&
              this.#previousRow !== row
            )
              throw new IndexCorruptionError("A unique index has two live rows for one key");
          }
          if (some && !this.#wanted(key, start, length)) {
            this.close();
            return count;
          }
          if (unique || some)
            for (let i = 0; i < length; i++) this.#previous[i] = key[start + i] ?? 0;
          this.#previousLength = length;
          this.#previousRow = row;
          if (out !== null) out[count] = this.index.table.locator(row);
          if (keys !== null) {
            if (keys.pos + length > keys.bytes.length)
              throw new RangeError("Index key exceeded captured cursor key capacity");
            keys.bytes.set(key.subarray(start, start + length), keys.pos);
            keys.pos += length;
            keys.offsets[count + 1] = keys.pos;
          }
          count++;
        }
        let ready = head.advance();
        if (ready instanceof Promise) {
          ready = (yield ready) as boolean;
          checked = 0;
        }
        if (this.#stopped()) return count;
        if (!ready) {
          rival = undefined;
          this.#pop();
          const next = this.#advanceChain(head);
          if (next !== null) this.#push(next);
        } else if (rival !== null) {
          order = this.#order(head, rival);
          if (order > 0) {
            rival = undefined;
            this.#sink(head);
          }
        }
        continue;
      }
      rival = undefined;
      const first = head,
        key = first.bytes(),
        start = first.keyStart(),
        length = first.keyEnd() - start,
        row = first.rowId;
      for (let i = 0; i < length; i++) this.#pair[i] = key[start + i] ?? 0;
      let put = false,
        dead = false;
      let endedRuns: RunRangeInput[] | null = null;
      for (;;) {
        const input = this.#pop();
        dead ||= input.tombstone;
        put ||= !input.tombstone;
        let ready = input.advance();
        if (ready instanceof Promise) ready = (yield ready) as boolean;
        if (this.#stopped()) return count;
        if (ready) this.#push(input);
        else if (input instanceof RunRangeInput) {
          endedRuns ??= [];
          endedRuns.push(input);
        }
        const next = this.#size > 0 ? need(this.#heap[0]) : null;
        if (next?.rowId !== row) break;
        if (compareBytes(next.bytes(), next.keyStart(), next.keyEnd(), this.#pair, 0, length) !== 0)
          break;
        if (taskClock.due()) yield yieldTask();
        if (this.#stopped()) return count;
      }
      if (endedRuns !== null) {
        for (const ended of endedRuns) {
          const next = this.#advanceChain(ended);
          if (next !== null) this.#push(next);
        }
      }
      if (!put || dead) continue;
      if (
        unique &&
        this.#previousLength === length &&
        compareBytes(this.#pair, 0, length, this.#previous, 0, length) === 0 &&
        this.#previousRow !== row
      )
        throw new IndexCorruptionError("A unique index has two live rows for one key");
      if (some && !this.#wanted(this.#pair, 0, length)) {
        this.close();
        return count;
      }
      if (unique || some) for (let i = 0; i < length; i++) this.#previous[i] = this.#pair[i] ?? 0;
      this.#previousLength = length;
      this.#previousRow = row;
      if (out !== null) out[count] = this.index.table.locator(row);
      if (keys !== null) {
        if (keys.pos + length > keys.bytes.length)
          throw new RangeError("Index key exceeded captured cursor key capacity");
        keys.bytes.set(this.#pair.subarray(0, length), keys.pos);
        keys.pos += length;
        keys.offsets[count + 1] = keys.pos;
      }
      count++;
    }
    if (!this.#stopped() && this.#size === 0) this.close();
    return count;
  }
  close(): void {
    if (!this.#closed) {
      this.#closed = true;
      this.#abort?.abort(cursorClosed());
    }
    if (!this.#busy) this.#dispose();
  }
  #dispose(): void {
    this.#prepared?.release();
    this.#prepared = null;
    for (const input of this.#inputs) input.close();
    this.#inputs = [];
    this.#chains.clear();
    this.#heap = [];
    this.#size = 0;
    this.#pair = EMPTY;
    this.#previous = EMPTY;
    if (this.#account !== null) {
      this.#account.free(this.#account.allocated);
      this.#account = null;
    }
    this.#ownedGrant?.close();
    this.#ownedGrant = null;
    this.#unlink?.();
    this.#unlink = null;
    this.#grant = null;
    this.#unwatch();
  }
}
