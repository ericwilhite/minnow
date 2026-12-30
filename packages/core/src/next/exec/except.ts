/**
 * Hash-count set operations (EXCEPT, INTERSECT and distinct UNION, each with or without ALL where
 * PostgreSQL has it), with radix spill and a bounded one-key collision fallback. Every distinct
 * row counts its copies on each side; the kind decides how many it emits.
 */
import { hasSeveralForms } from "../keys/structural-key.js";
import type { Grant } from "../memory/governor.js";
import type { SpillService } from "../spill/contract.js";
import type { PhysicalType } from "../types.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  newDictionaryId,
  type Batch,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";
import { int64At } from "../vector/int64.js";
import { ColumnStore } from "./column-store.js";
import { ExecutionError, UnsupportedPlanError, noRoom } from "./errors.js";
import { RecordCheckpoint } from "./record-checkpoint.js";
import { ExceptTape, TAPE_FIXED_BYTES } from "./except-tape.js";
import { KeyLayout, KeyScratch, KeyWork, equalJob, extractKeysJob } from "./join-keys.js";
import { isValidSlot, slotOf, validAt } from "./kernels/vectors.js";
import {
  afterYield,
  yieldTask,
  YIELD_INTERVAL_MS,
  type Operator,
  type Transfer,
} from "./pipeline.js";
import { Slice, runSliced } from "./slices.js";
import { PageWriter, SpillFiles } from "./spill-pages.js";
import { Charge, Pool, SpillIo } from "./spill-pool.js";

/** Keys (dictionary codes, int32 values) whose entry the ingest fast path remembers. */
const CACHED_KEYS = 4096;
/** The caches' charge: a code slot is 8 bytes, a Map entry under 80. */
const CACHE_BYTES = CACHED_KEYS * 88;
/** Keys up to this size compare and copy in place on the ingest fast path. */
const FAST_KEY_BYTES = 4096;
function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}
const PARTITIONS = 8,
  LAST_LEVEL = 11;
const COUNT: PhysicalType = { kind: "int64" };
const MAX_COUNT = (1n << 63n) - 1n;
interface Location {
  tape: ExceptTape;
  ref: { offset: number; length: number; checksum: number };
  row: number;
}
function ownLocation(location: Location): Location {
  return { tape: location.tape, row: location.row, ref: { ...location.ref } };
}
interface Entry {
  readonly key: Uint8Array;
  readonly hash: number;
  readonly second: number;
  row: number;
  rowBytes: number;
  ordinal: bigint;
  bytes: number;
  location?: Location;
  readonly next: Entry | null;
  left: bigint;
  right: bigint;
  /** Input rows counted on the fast path, not yet in `left`/`right` (`foldPending`). */
  pendingLeft: number;
  pendingRight: number;
}
/** Moves an entry's pending fast-path counts into its exact counts. */
function foldPending(entry: Entry): void {
  if (entry.pendingLeft === 0 && entry.pendingRight === 0) return;
  entry.left += BigInt(entry.pendingLeft);
  entry.right += BigInt(entry.pendingRight);
  entry.pendingLeft = 0;
  entry.pendingRight = 0;
  if (entry.left > MAX_COUNT || entry.right > MAX_COUNT)
    throw new ExecutionError("EXCEPT count overflow", "MINNOW_EXCEPT_COUNT", "22003");
}
interface Children {
  tapes: ExceptTape[];
  stores: ColumnStore[];
}
interface ExceptContext {
  readonly grant: Grant;
  readonly spill: SpillService;
  readonly queryId: number;
  readonly signal?: AbortSignal;
  /** Collision stress seam; production uses all hash bits. */
  readonly hashMask?: number;
}
/** Which set operation the hash-count operator computes. */
type SetOperationKind = "except" | "intersect" | "union";

export function exceptKeyLayout(types: readonly PhysicalType[], label = "EXCEPT"): KeyLayout {
  if (types.length === 0 || types.length > 31)
    throw new UnsupportedPlanError(`${label} needs 1 to 31 key columns`, { construct: "setOp" });
  if (types.some((type) => type.kind === "text" && type.fixed === true))
    throw new UnsupportedPlanError(`${label} blank-padded CHAR equality`, { construct: "setOp" });
  try {
    return new KeyLayout(
      types,
      types.map(() => true),
    );
  } catch (error) {
    if (error instanceof UnsupportedPlanError)
      throw new UnsupportedPlanError(`${label} key type`, { construct: "setOp" });
    throw error;
  }
}
function reserve(types: readonly PhysicalType[]): number {
  return (2 << 20) + PARTITIONS * (types.length + 3) * 8192;
}
export function exceptMinimumBytes(types: readonly PhysicalType[]): number {
  const layout = exceptKeyLayout(types);
  return reserve(types) + (2 << 20) + KeyScratch.bytes(layout, 1);
}
function countAt(vector: Vector | undefined, row: number): bigint {
  if (vector === undefined) throw new Error("Missing EXCEPT count");
  const [flat, slot] = slotOf(vector, row);
  if (flat.data.layout !== "int64") throw new Error("Invalid EXCEPT count");
  return int64At(flat.data.values, slot);
}

/**
 * Copies of one distinct row, from its counts on each side (PostgreSQL): EXCEPT ALL keeps
 * left - right, INTERSECT ALL min(left, right); without ALL each keeps one row that qualifies;
 * distinct UNION keeps one of every row on either side.
 */
function copiesOf(kind: SetOperationKind, all: boolean, left: bigint, right: bigint): bigint {
  switch (kind) {
    case "except":
      return all ? left - right : left > 0n && right === 0n ? 1n : 0n;
    case "intersect":
      return all ? (left < right ? left : right) : left > 0n && right > 0n ? 1n : 0n;
    case "union":
      return left > 0n || right > 0n ? 1n : 0n;
  }
}

/** Only immutable row/count records survive an execution phase boundary. */
export interface ExceptCheckpoint {
  readonly records: RecordCheckpoint;
  readonly leftDone: boolean;
  readonly leftOrdinal: bigint;
  readonly recordBytes: number;
  readonly profile: ExceptOperator["profile"];
}

export class ExceptOperator {
  readonly left: Operator;
  readonly right: Operator;
  readonly profile = { rowsIn: 0, rowsOut: 0, spilledBytes: 0, spillPasses: 0, collisionPasses: 0 };
  readonly #charge: Charge;
  readonly #pool: Pool;
  readonly #files: SpillFiles;
  readonly #pages: PageWriter;
  readonly #io: SpillIo;
  #scratch: KeyScratch;
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  readonly #work = new KeyWork();
  readonly #recordTypes: readonly PhysicalType[];
  readonly #table = new Map<number, Entry>();
  readonly #keep: number;
  /** Equal values of these key types can print differently (-0, NUMERIC scale, intervals). */
  readonly #presentational: boolean;
  /** Entries by dictionary code of `#codeDictionary`, and by int32 value, for the input fast
   * path: at most `CACHED_KEYS` each, charged `CACHE_BYTES` while held, dropped on reset. */
  readonly #codeEntries: Entry[] = [];
  #codeDictionary = -1;
  #codeDictVec: FlatVector | null = null;
  readonly #intEntries = new Map<number, Entry>();
  #cacheCharged = false;
  #cacheRefused = false;
  /** The `words` key scratch as bytes, made again when the scratch is replaced. */
  #wordsKey: Uint8Array | null = null;
  #store: ColumnStore;
  #entryBytes = 0;
  #rowCredit = 0;
  #ioBytes = 0;
  #children: Children | null = null;
  #pending: Promise<void> = Promise.resolve();
  #disposed: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;
  readonly #codes: Int32Array;
  readonly #nulls: Uint32Array;
  readonly #counts: readonly [BigInt64Array, BigInt64Array, BigInt64Array];
  #leftOrdinal = 0n;
  #leftDone = false;
  #priorSpilled = 0;
  readonly #countVectors: readonly Vector[];
  readonly closed: Promise<void>;
  #resolveClosed!: () => void;
  #rejectClosed!: (reason: unknown) => void;
  constructor(
    readonly types: readonly PhysicalType[],
    readonly all: boolean,
    readonly context: ExceptContext,
    readonly downstream: Operator,
    readonly kind: SetOperationKind = "except",
  ) {
    const layout = exceptKeyLayout(types);
    this.#keep = reserve(types);
    this.#presentational = types.some(hasSeveralForms);
    this.#charge = new Charge(context.grant);
    this.#pool = new Pool(this.#charge, exceptMinimumBytes(types));
    // Tag I/O suballocations so reserved I/O room is not counted twice once occupied.
    const ioPool = new Proxy(this.#pool, {
      get: (target, property) => {
        if (property === "allocate")
          return (bytes: number) => {
            if (!target.allocate(bytes)) return false;
            this.#ioBytes += bytes;
            return true;
          };
        if (property === "free")
          return (bytes: number) => {
            this.#ioBytes -= bytes;
            // To the room that `#headroom` counts on, not to the grant: rows would keep it.
            target.free(bytes, true);
          };
        const value: unknown = Reflect.get(target, property, target);
        return typeof value === "function"
          ? (value as (...args: unknown[]) => unknown).bind(target)
          : value;
      },
    });
    // File write batching is optional. Bound it across every open partition; a service
    // that cannot obtain a cache writes pages directly instead of pinning one per file.
    let cached = 0;
    this.#files = new SpillFiles(context.spill, context.queryId, {
      allocate: (bytes) => {
        if (cached + bytes > 256 * 1024 || !ioPool.allocate(bytes)) return false;
        cached += bytes;
        return true;
      },
      free: (bytes) => {
        cached -= bytes;
        ioPool.free(bytes);
      },
    });
    this.#pages = new PageWriter(ioPool, 16 * 1024);
    this.#io = new SpillIo(
      ioPool,
      this.#files,
      this.#pages,
      context,
      () => this.#check(),
      () => this.#pace(),
    );
    this.#scratch = new KeyScratch(layout, 1, ioPool);
    if (!this.#pool.allocate(4 * BATCH_ROWS + 4096))
      throw new RangeError("EXCEPT fixed scratch must be admitted");
    this.#codes = new Int32Array(BATCH_ROWS);
    this.#nulls = new Uint32Array((BATCH_ROWS + 31) >>> 5);
    this.#counts = [new BigInt64Array(1), new BigInt64Array(1), new BigInt64Array(1)];
    this.#recordTypes = [...types, COUNT, COUNT, COUNT];
    this.#countVectors = this.#counts.map((values): Vector => ({
      form: "constant",
      type: COUNT,
      length: 65536,
      value: {
        form: "flat",
        type: COUNT,
        length: 1,
        validity: null,
        data: { layout: "int64", values: { repr: "int64", values } },
      },
    }));
    this.#store = this.#newStore();
    this.closed = new Promise((resolve, reject) => {
      this.#resolveClosed = resolve;
      this.#rejectClosed = reject;
    });
    // The runtime observes cleanup; avoid an unhandled rejection between an abort and disposal.
    this.closed.catch(() => undefined);
    this.left = this.#input(false);
    this.right = this.#input(true);
  }
  #check(): void {
    if (this.context.signal?.aborted) throw this.context.signal.reason;
    if (this.#aborted) throw this.#reason;
  }
  #pace(): Promise<void> | null {
    this.#check();
    return this.#slice.due()
      ? yieldTask().then(() => {
          afterYield(this.#slice.clock);
          this.#check();
        })
      : null;
  }
  #headroom(): number {
    return Math.max(0, this.#keep - this.#ioBytes);
  }
  #newStore(): ColumnStore {
    return new ColumnStore(
      this.types,
      {
        allocate: (bytes) => {
          if (bytes <= this.#rowCredit) {
            this.#rowCredit -= bytes;
            return true;
          }
          return this.#pool.allocate(bytes, this.#headroom());
        },
        free: (bytes) => this.#pool.free(bytes),
      },
      { chunkRows: 256, varlenBytes: 256 },
    );
  }
  #input(right: boolean): Operator {
    return {
      push: (batch, transfer?: Transfer) => {
        try {
          this.#check();
        } catch (error) {
          transfer?.release();
          throw error;
        }
        this.#pending = this.#ingest(batch, right).finally(() => transfer?.release());
        return "blocked";
      },
      ready: () => this.#pending,
      finish: () => {
        if (right) return (this.#pending = this.#finish());
        this.#leftDone = true;
      },
      abort: (reason) => this.abort(reason),
    };
  }
  get spilledBytes(): number {
    return this.#priorSpilled + this.#files.written;
  }
  get leftComplete(): boolean {
    return this.#leftDone;
  }
  /** Pressure only: collapse resident entries to their exact counted records, copy
   * existing spill records, then detach every native writer before admission waits.
   * Counts and first-left ordinals restore directly; input rows are never replayed. */
  checkpoint(): Promise<ExceptCheckpoint> {
    const prior = this.#pending;
    const work = (async () => {
      await prior;
      this.#check();
      const records = new RecordCheckpoint(this.#io, this.context.spill, this.#recordTypes);
      try {
        await this.#flush(0);
        const children = this.#children;
        if (children) {
          for (let i = 0; i < children.tapes.length; i++) {
            const tape = children.tapes[i],
              store = children.stores[i];
            if (!tape || !store) throw new Error("Missing EXCEPT checkpoint partition");
            await tape.flush(store);
            await tape.each(this.#recordTypes, async (columns, rows) =>
              records.write(columns, 0, rows),
            );
          }
        }
        await records.seal();
        this.#check();
        return {
          records,
          leftDone: this.#leftDone,
          leftOrdinal: this.#leftOrdinal,
          recordBytes: records.files.written,
          profile: {
            ...this.profile,
            spilledBytes: this.#priorSpilled + this.#files.written + records.files.written,
          },
        };
      } catch (error) {
        await records.close().catch(() => undefined);
        throw error;
      }
    })();
    this.#pending = work.then(() => undefined);
    void this.#pending.catch(() => undefined);
    return work;
  }
  restore(checkpoint: ExceptCheckpoint): Promise<void> {
    const prior = this.#pending;
    const work = (async () => {
      await prior;
      this.#check();
      await checkpoint.records.read(this.#io, async (columns, rows) => {
        for (let row = 0; row < rows; row++) {
          const pace = this.#pace();
          if (pace !== null) await pace;
          await this.#add(
            columns,
            row,
            countAt(columns[this.types.length], row),
            countAt(columns[this.types.length + 1], row),
            0,
            countAt(columns[this.types.length + 2], row),
          );
        }
      });
      this.#leftDone = checkpoint.leftDone;
      this.#leftOrdinal = checkpoint.leftOrdinal;
      Object.assign(this.profile, checkpoint.profile);
      this.#priorSpilled =
        checkpoint.profile.spilledBytes + checkpoint.records.files.written - checkpoint.recordBytes;
      await checkpoint.records.close();
    })();
    this.#pending = work;
    void work.catch(() => undefined);
    return work;
  }
  async #ingest(batch: Batch, right: boolean): Promise<void> {
    const count = batch.selection?.count ?? batch.length;
    const width = this.types.length;
    // The key columns once per batch, not a copy per row.
    const keys = batch.columns.length === width ? batch.columns : batch.columns.slice(0, width);
    const left = right ? 0n : 1n,
      rightCount = right ? 1n : 0n;
    for (let k = 0; k < count; k++) {
      // A fast row is a few hundred nanoseconds: read the clock every 16 rows (the general path
      // paces its own steps).
      if ((k & 15) === 0) {
        const pace = this.#pace();
        if (pace !== null) await pace;
      }
      const row = batch.selection?.rows[k] ?? k;
      const ordinal = right ? MAX_COUNT : ++this.#leftOrdinal;
      // Most rows finish in this task without a wait; the rest take the general path.
      const fast = this.#addFast(keys, row, left, ordinal);
      if (fast !== true) {
        if (fast !== false) await fast;
        await this.#add(batch.columns, row, left, rightCount, 0, ordinal);
      }
      if (this.#pool.owes) {
        this.#shrinkKeys();
        await this.#flush(0);
      }
      this.profile.rowsIn++;
    }
  }
  #shrinkKeys(): void {
    const scratch = this.#scratch;
    scratch.encoded?.close();
    scratch.encodedParts?.close();
    this.#io.pool.free(
      scratch.words.byteLength +
        scratch.nulls.byteLength +
        scratch.hashes.byteLength +
        scratch.hashes2.byteLength +
        scratch.slots.byteLength,
    );
    this.#scratch = new KeyScratch(scratch.layout, 1, this.#io.pool);
    this.#pool.settle();
  }
  /**
   * `#add` for an input row (level 0, no spill location, no peel) when it completes in this task:
   * its key encodes within the slice, compares in place, and a new representative fits the pool.
   * Returns true when the row is counted; false, having changed nothing, to run `#add` from the
   * start; or a Promise that yields the task when the slice came due, after which `#add` runs
   * without re-doing discarded work. Same entries, charges and first-LEFT representatives as `#add`.
   */
  #addFast(
    keys: readonly Vector[],
    row: number,
    left: bigint,
    ordinal: bigint,
  ): boolean | Promise<void> {
    // One dictionary-coded key column: rows with the same code are the same entry until the
    // table is reset, so a repeated code skips encoding, hashing and the probe.
    // One int32/date key column: likewise by value (equal values, equal keys).
    const single = keys.length === 1 ? keys[0] : undefined;
    let code = -1,
      int: number | null = null;
    if (
      single !== undefined &&
      single.form !== "constant" &&
      (single.form === "dictionary" || single.data.layout === "i32") &&
      validAt(single.validity, row) &&
      this.#cacheReady()
    ) {
      if (single.form === "dictionary") {
        code = single.codes[row] ?? 0;
        if (
          this.#codeDictionary !== single.dictionaryId ||
          this.#codeDictVec !== single.dictionary
        ) {
          this.#codeEntries.length = 0;
          this.#codeDictionary = single.dictionaryId;
          this.#codeDictVec = single.dictionary;
        }
        const known = code < CACHED_KEYS ? this.#codeEntries[code] : undefined;
        if (known !== undefined) return this.#count(known, left, ordinal);
      } else if (single.data.layout === "i32") {
        int = single.data.values[row] ?? 0;
        const known = this.#intEntries.get(int);
        if (known !== undefined) return this.#count(known, left, ordinal);
      }
    }
    const scratch = this.#scratch;
    const job = extractKeysJob(keys, null, row, 1, scratch, this.#work, this.#slice);
    const step = job.next();
    if (step.done !== true) {
      job.return(0);
      const pause = step.value ?? yieldTask();
      return pause.then(() => {
        afterYield(this.#slice.clock);
        this.#check();
      });
    }
    if (step.value !== 1) return false;
    let key: Uint8Array;
    if (scratch.layout.family === "words") {
      const words = scratch.words.buffer;
      let view = this.#wordsKey;
      if (view?.buffer !== words) {
        view = new Uint8Array(words, 0, 4 * scratch.layout.width);
        this.#wordsKey = view;
      }
      key = view;
    } else {
      const encoded = scratch.encoded;
      if (encoded === null) return false;
      key = encoded.key(0);
    }
    // Longer keys compare and copy in paced steps.
    if (key.length > FAST_KEY_BYTES) return false;
    const mask = this.context.hashMask ?? 0xffff_ffff;
    const hash = ((scratch.hashes[0] ?? 0) & mask) >>> 0,
      second = ((scratch.hashes2[0] ?? 0) & mask) >>> 0;
    let entry: Entry | null = this.#table.get(hash) ?? null;
    while (entry !== null && (entry.second !== second || !sameBytes(key, entry.key)))
      entry = entry.next;
    if (entry === null) {
      // Payload buffer capacity, key buffer header, entry, hash slot and bigint overlap.
      const bytes = key.length + 6 * 64 + 128;
      const rowNeed = this.#store.appendNeed(keys, row);
      const need = bytes + rowNeed;
      if (!this.#pool.allocate(need, this.#headroom())) return false;
      this.#rowCredit = need - bytes;
      const id = this.#store.rows;
      if (this.#store.append(keys, null, row, 1) !== 1) {
        this.#pool.free(bytes + this.#rowCredit);
        this.#rowCredit = 0;
        return false;
      }
      this.#pool.free(this.#rowCredit);
      this.#rowCredit = 0;
      entry = {
        key: key.slice(),
        hash,
        second,
        row: id,
        ordinal,
        rowBytes: Math.max(rowNeed, key.length + 64 * this.types.length + 256),
        bytes,
        next: this.#table.get(hash) ?? null,
        left: 0n,
        right: 0n,
        pendingLeft: 0,
        pendingRight: 0,
      };
      this.#entryBytes += bytes;
      this.#table.set(hash, entry);
    }
    if (code >= 0 && code < CACHED_KEYS) this.#codeEntries[code] = entry;
    else if (int !== null && this.#intEntries.size < CACHED_KEYS) this.#intEntries.set(int, entry);
    return this.#count(entry, left, ordinal);
  }
  /** Whether the input caches may be used: their fixed charge is held (taken on first use and
   * after each reset; refused room means no cache until the next reset). */
  #cacheReady(): boolean {
    if (this.#cacheCharged) return true;
    if (this.#cacheRefused) return false;
    if (this.#pool.allocate(CACHE_BYTES, this.#headroom())) this.#cacheCharged = true;
    else this.#cacheRefused = true;
    return this.#cacheCharged;
  }
  #dropCaches(): void {
    this.#codeEntries.length = 0;
    this.#codeDictionary = -1;
    this.#codeDictVec = null;
    this.#intEntries.clear();
    if (this.#cacheCharged) this.#pool.free(CACHE_BYTES);
    this.#cacheCharged = false;
    this.#cacheRefused = false;
  }
  /** Counts an input row (one side only) on its entry; false when `#add` must replace the
   * representative instead (nothing changed). */
  #count(entry: Entry, left: bigint, ordinal: bigint): boolean {
    if (left > 0n && ordinal < entry.ordinal) {
      // An earlier LEFT row of a type whose equal values print differently replaces the
      // representative: `#add` copies it.
      if (this.#presentational) return false;
      entry.ordinal = ordinal;
    }
    // Input rows count one at a time: a plain number, folded into the exact counts before any
    // reader sees them (`#entries`). It stays exact far past any row count a query reaches.
    if (left !== 0n) entry.pendingLeft++;
    else entry.pendingRight++;
    return true;
  }
  async #key(
    columns: readonly Vector[],
    row: number,
    level: number,
    mayFlush: boolean,
    rowNeed: () => number,
    pageBytes: number,
  ): Promise<Uint8Array> {
    const extract = () =>
      runSliced(
        extractKeysJob(columns, null, row, 1, this.#scratch, this.#work, this.#slice),
        this.#slice,
        () => this.#check(),
      );
    if ((await extract()) !== 1) {
      if (mayFlush) await this.#flush(level);
      if ((await extract()) !== 1) {
        // Encoding, a copied hash key and the representative coexist. Prepay that
        // entire transition before taking its ONE loan; spill replaces the encoder
        // with a page, rather than requesting another loan while the key is live.
        await this.#io.need(
          Math.max(2 * this.#scratch.requiredBytes + rowNeed(), 3 * pageBytes) + this.#keep,
        );
        if ((await extract()) !== 1) throw noRoom("except", this.#scratch.rowBytes, "a row's key");
      }
    }
    if (this.#scratch.layout.family === "words")
      return new Uint8Array(this.#scratch.words.buffer, 0, 4 * this.#scratch.layout.width);
    const encoded = this.#scratch.encoded;
    if (encoded === null) throw new Error("Missing EXCEPT equality key");
    return encoded.key(0);
  }
  async #find(key: Uint8Array, hash: number, second: number): Promise<Entry | null> {
    for (let entry = this.#table.get(hash) ?? null; entry !== null; entry = entry.next) {
      if (
        entry.second === second &&
        (await runSliced(
          equalJob(key, 0, key.length, entry.key, 0, entry.key.length, this.#work, this.#slice),
          this.#slice,
          () => this.#check(),
        ))
      )
        return entry;
    }
    return null;
  }
  async #add(
    columns: readonly Vector[],
    row: number,
    left: bigint,
    right: bigint,
    level: number,
    ordinal: bigint,
    peel?: (columns: readonly Vector[], row: number) => Promise<void>,
    location?: Location,
  ): Promise<void> {
    const key = await this.#key(
      columns.slice(0, this.types.length),
      row,
      level,
      peel === undefined,
      () => (location === undefined ? this.#store.appendNeed(columns, row) : 0),
      location?.ref.length ?? 0,
    );
    const mask = this.context.hashMask ?? 0xffff_ffff;
    const hash = ((this.#scratch.hashes[0] ?? 0) & mask) >>> 0,
      second = ((this.#scratch.hashes2[0] ?? 0) & mask) >>> 0;
    let entry = await this.#find(key, hash, second);
    if (entry === null && peel !== undefined && this.#table.size > 0) {
      await peel(columns, row);
      return;
    }
    if (entry === null) {
      // Payload buffer capacity, key buffer header, entry, hash slot and bigint overlap.
      const bytes = key.length + 6 * 64 + 128 + (location === undefined ? 0 : 256);
      let rowNeed = location === undefined ? this.#store.appendNeed(columns, row) : 0;
      let need = bytes + rowNeed;
      if (!this.#pool.allocate(need, this.#headroom())) {
        await this.#flush(level);
        rowNeed = location === undefined ? this.#store.appendNeed(columns, row) : 0;
        need = bytes + rowNeed;
        if (!this.#pool.allocate(need, this.#headroom())) {
          // Dropping the encoder funds its replacement page payload, but not
          // that page's headers/views, directory nodes and allocation rounding.
          await this.#io.need(need + Math.max(this.#headroom(), 128 * 1024));
          if (!this.#pool.allocate(need, this.#headroom())) throw noRoom("except", need, "a row");
        }
      }
      this.#rowCredit = need - bytes;
      const id = location === undefined ? this.#store.rows : -1;
      if (
        location === undefined &&
        this.#store.append(columns.slice(0, this.types.length), null, row, 1) !== 1
      ) {
        this.#pool.free(bytes + this.#rowCredit);
        this.#rowCredit = 0;
        if (this.#table.size === 0) throw noRoom("except", rowNeed, "a row");
        await this.#flush(level);
        return this.#add(columns, row, left, right, level, ordinal, peel, location);
      }
      this.#pool.free(this.#rowCredit);
      this.#rowCredit = 0;
      const copy = new Uint8Array(key.length);
      for (let offset = 0; offset < key.length; offset += 8192) {
        copy.set(key.subarray(offset, offset + 8192), offset);
        await this.#pace();
      }
      entry = {
        key: copy,
        hash,
        second,
        row: id,
        ordinal,
        ...(location === undefined ? {} : { location: ownLocation(location) }),
        rowBytes: Math.max(
          rowNeed,
          location?.ref.length ?? 0,
          key.length + 64 * this.types.length + 256,
        ),
        bytes,
        next: this.#table.get(hash) ?? null,
        left: 0n,
        right: 0n,
        pendingLeft: 0,
        pendingRight: 0,
      };
      this.#entryBytes += bytes;
      this.#table.set(hash, entry);
    }
    // Equality does not imply identical presentation (-0, NUMERIC scale, 1 month/30 days).
    // Preserve the first LEFT representative, even when spill pages are read in reverse order.
    if (left > 0n && ordinal < entry.ordinal) {
      if (location !== undefined) {
        if (entry.location === undefined) {
          if (!this.#pool.allocate(256, this.#headroom())) {
            await this.#flush(level);
            return this.#add(columns, row, left, right, level, ordinal, peel, location);
          }
          entry.bytes += 256;
          this.#entryBytes += 256;
        }
        if (entry.location === undefined) entry.location = ownLocation(location);
        else {
          entry.location.tape = location.tape;
          entry.location.row = location.row;
          entry.location.ref.offset = location.ref.offset;
          entry.location.ref.length = location.ref.length;
          entry.location.ref.checksum = location.ref.checksum;
        }
        entry.row = -1;
        entry.rowBytes = Math.max(location.ref.length, key.length + 64 * this.types.length + 256);
      } else if (this.#presentational) {
        if (peel !== undefined) {
          this.#store.close();
          this.#store = this.#newStore();
        }
        const need = this.#store.appendNeed(columns, row);
        if (!this.#pool.allocate(need, this.#headroom())) {
          await this.#flush(level);
          return this.#add(columns, row, left, right, level, ordinal, peel, location);
        }
        this.#rowCredit = need;
        const id = this.#store.rows;
        if (this.#store.append(columns.slice(0, this.types.length), null, row, 1) !== 1) {
          this.#pool.free(this.#rowCredit);
          this.#rowCredit = 0;
          await this.#flush(level);
          return this.#add(columns, row, left, right, level, ordinal, peel, location);
        }
        this.#pool.free(this.#rowCredit);
        this.#rowCredit = 0;
        entry.row = id;
        delete entry.location;
        entry.rowBytes = Math.max(need, key.length + 64 * this.types.length + 256);
      }
      entry.ordinal = ordinal;
    }
    foldPending(entry);
    entry.left += left;
    entry.right += right;
    if (entry.left > MAX_COUNT || entry.right > MAX_COUNT)
      throw new ExecutionError("EXCEPT count overflow", "MINNOW_EXCEPT_COUNT", "22003");
  }
  *#entries(): Generator<Entry> {
    for (const head of this.#table.values())
      for (let entry: Entry | null = head; entry !== null; entry = entry.next) {
        foldPending(entry);
        yield entry;
      }
  }
  #columns(row: number): { columns: Vector[]; row: number } {
    const chunk = row >>> this.#store.chunkShift;
    return {
      columns: this.types.map((_, c) => this.#store.chunk(c, chunk)),
      row: row & this.#store.chunkMask,
    };
  }
  async #value(
    entry: Entry,
    use: (columns: readonly Vector[], row: number) => Promise<void>,
  ): Promise<void> {
    const location = entry.location;
    if (location !== undefined) {
      await location.tape.withPage(location.ref, this.#recordTypes, (columns) =>
        use(columns.slice(0, this.types.length), location.row),
      );
    } else {
      const value = this.#columns(entry.row);
      await use(value.columns, value.row);
    }
  }
  #newChildren(): Children {
    return {
      tapes: Array.from({ length: PARTITIONS }, (_, p) => new ExceptTape(this.#io, p)),
      stores: Array.from(
        { length: PARTITIONS },
        () =>
          new ColumnStore(this.#recordTypes, this.#io.pool, {
            chunkRows: 64,
            targetBytes: 16 * 1024,
            varlenBytes: 256,
          }),
      ),
    };
  }
  async #flush(level: number): Promise<void> {
    if (this.#table.size === 0) return;
    if (this.#children === null) await this.#io.need(PARTITIONS * TAPE_FIXED_BYTES);
    const children = (this.#children ??= this.#newChildren());
    for (const entry of this.#entries()) {
      await this.#pace();
      const partition = (entry.hash >>> ((level % LAST_LEVEL) * 3)) & (PARTITIONS - 1);
      const tape = children.tapes[partition],
        store = children.stores[partition];
      if (tape === undefined || store === undefined) throw new Error("Missing EXCEPT partition");
      await this.#value(entry, async (columns, row) => {
        this.#counts[0][0] = entry.left;
        this.#counts[1][0] = entry.right;
        this.#counts[2][0] = entry.ordinal;
        await tape.stage(store, [...columns, ...this.#countVectors], row);
      });
    }
    this.#reset();
  }
  #reset(): void {
    this.#table.clear();
    this.#dropCaches();
    this.#pool.free(this.#entryBytes);
    this.#entryBytes = 0;
    this.#store.close();
    this.#store = this.#newStore();
  }
  async #emit(): Promise<void> {
    for (const entry of this.#entries()) {
      let copies = copiesOf(this.kind, this.all, entry.left, entry.right);
      if (copies <= 0n) continue;
      await this.#value(entry, async (columns, row) => {
        while (copies > 0n) {
          await this.#pace();
          const limit = Math.max(
            1,
            Math.min(BATCH_ROWS, Math.floor(BATCH_TARGET_BYTES / entry.rowBytes)),
          );
          const n = Number(copies > BigInt(limit) ? BigInt(limit) : copies);
          this.#codes.fill(row, 0, n);
          const output: Vector[] = columns.map((dictionary) => {
            if (dictionary.form !== "flat") throw new Error("EXCEPT representatives must be flat");
            return {
              form: "dictionary",
              type: dictionary.type,
              length: n,
              codes: this.#codes,
              validity: isValidSlot(dictionary, row) ? null : this.#nulls,
              dictionary,
              dictionaryId: newDictionaryId(),
            };
          });
          const batch: Batch = { columns: output, length: n, selection: null };
          if (this.downstream.push(batch) === "blocked") await this.downstream.ready();
          this.profile.rowsOut += n;
          copies -= BigInt(n);
        }
      });
    }
  }
  async #drain(level: number): Promise<void> {
    if (this.#children === null) {
      await this.#emit();
      this.#reset();
      return;
    }
    await this.#flush(level);
    const children = this.#children;
    this.#children = null;
    for (let p = 0; p < PARTITIONS; p++) {
      const tape = children.tapes[p],
        store = children.stores[p];
      if (tape === undefined || store === undefined) throw new Error("Missing EXCEPT partition");
      await tape.flush(store);
      store.close();
    }
    for (const tape of children.tapes) {
      if (tape.rows > 0) await this.#merge(tape, level + 1);
      await tape.close();
    }
  }
  #pageStepBytes(bytes: number): number {
    // One copied key coexists with up to three I/O representations (read,
    // encoder and replacement page). The reserved I/O headroom overlaps those
    // buffers: summing both would refuse a spill that fits the existing cap.
    return bytes + Math.max(3 * bytes, this.#headroom()) + 128 * 1024;
  }
  async #merge(tape: ExceptTape, level: number): Promise<void> {
    this.profile.spillPasses++;
    if (level >= LAST_LEVEL) {
      await this.#peel(tape);
      return;
    }
    const pageStep: { release: (() => void) | null } = { release: null };
    try {
      await tape.each(
        this.#recordTypes,
        async (columns, rows, ref) => {
          for (let row = 0; row < rows; row++) {
            await this.#pace();
            await this.#add(
              columns,
              row,
              countAt(columns[this.types.length], row),
              countAt(columns[this.types.length + 1], row),
              level,
              countAt(columns[this.types.length + 2], row),
              undefined,
              rows === 1 && ref.length > this.#keep / 4 ? { tape, ref, row } : undefined,
            );
          }
          if (pageStep.release) {
            // Keep the preflight through read/key/copy/write, including frees
            // that temporarily leave fewer than the pool's base bytes live.
            this.#shrinkKeys();
            await this.#flush(level);
            pageStep.release();
            pageStep.release = null;
          }
        },
        async (ref) => {
          if (ref.length > this.#keep / 4) {
            if (this.#table.size > 0) await this.#flush(level);
            this.#shrinkKeys();
            pageStep.release = this.#pool.pinStep();
            await this.#io.need(this.#pageStepBytes(ref.length));
          }
        },
      );
    } finally {
      pageStep.release?.();
    }
    await this.#drain(level);
  }
  async #peel(tape: ExceptTape): Promise<void> {
    let input = tape;
    for (;;) {
      this.profile.collisionPasses++;
      this.#shrinkKeys();
      const releasePass = this.#pool.pinStep();
      try {
        await this.#io.need(this.#pageStepBytes(input.maxPageBytes));
        const rest = new ExceptTape(this.#io, LAST_LEVEL);
        const staging = new ColumnStore(this.#recordTypes, this.#io.pool, {
          chunkRows: 64,
          targetBytes: 16 * 1024,
          varlenBytes: 256,
        });
        await input.each(this.#recordTypes, async (columns, rows, ref) => {
          for (let row = 0; row < rows; row++) {
            await this.#pace();
            await this.#add(
              columns,
              row,
              countAt(columns[this.types.length], row),
              countAt(columns[this.types.length + 1], row),
              LAST_LEVEL,
              countAt(columns[this.types.length + 2], row),
              (values, at) => rest.stage(staging, values, at),
              { tape: input, ref, row },
            );
          }
        });
        await rest.flush(staging);
        staging.close();
        await this.#emit();
        this.#reset();
        if (input !== tape) await input.close();
        if (rest.rows === 0) {
          await rest.close();
          return;
        }
        input = rest;
      } finally {
        this.#shrinkKeys();
        releasePass();
      }
    }
  }
  async #finish(): Promise<void> {
    try {
      this.#check();
      await this.#drain(0);
      this.profile.spilledBytes = this.#priorSpilled + this.#files.written;
      await this.downstream.finish();
    } finally {
      await this.#dispose();
    }
  }
  #dispose(): Promise<void> {
    return (this.#disposed ??= (async () => {
      try {
        await this.#files.closeAll();
      } finally {
        this.#table.clear();
        this.#dropCaches();
        for (const store of this.#children?.stores ?? []) store.close();
        this.#children = null;
        this.#store.close();
        this.#scratch.encoded?.close();
        this.#scratch.encodedParts?.close();
        this.#pages.close();
        this.#pool.close();
      }
    })().then(
      () => this.#resolveClosed(),
      (error: unknown) => {
        this.#rejectClosed(error);
        throw error;
      },
    ));
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    try {
      this.downstream.abort(reason);
    } finally {
      this.#pending
        .catch(() => undefined)
        .then(() => this.#dispose())
        .catch(() => undefined);
    }
  }
}
