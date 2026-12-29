/**
 * The IndexedDB backend: the store contract (contract.ts) for browsers without OPFS (Safari and
 * Firefox private browsing), over an `IdbDatabaseLike` (idb-like.ts):
 * the platform's IndexedDB in browsers, the simulated one (sim-idb.ts) in the storage kit.
 *
 * ## Fence (`epoch`)
 * Acquisition takes the Web Lock, then bumps a durable epoch record in one strict transaction.
 * Every transaction, reads included, reads the epoch first, inside itself, and aborts with
 * `OwnershipLostError` if it moved, so a stale owner that resumes changes nothing, whatever it
 * staged, and reads nothing a newer owner may have rearranged (matching OPFS, which closes a
 * fenced owner's handles so its reads fail the same way). A stolen lock also fails the
 * lease at once.
 *
 * ## Layout (one database `minnow-core:<name>`, eight object stores)
 * - `meta`: `epoch`, the two log header slots (`header-0`, `header-1`) and `flush` (written by
 *   each `flushLog`, so the strict commit has something to commit).
 * - `roots`: the two root slots (`slot-0`, `slot-1`) in root-slot.ts's encoding. A publish puts
 *   one in a strict transaction; the other keeps the previous root.
 * - `data`, `log`, `spill`: byte spaces (idb-bytes.ts): disjoint records of ≤ 256 KiB keyed by
 *   offset, each with an entry in `data-index`, `log-index` or `spill-index` (offset → length).
 *   Data/log open loads only the last index boundary. Reads select records from the persisted
 *   index; writes select at most two boundary records and delete interior ranges in the same
 *   transaction. Full orphan/missing-record validation runs in audit and test-build open.
 *   Gaps read as zeros. Freed space
 *   is deleted (`releaseData`), which returns it to the platform: unlike OPFS, IndexedDB does give
 *   quota back.
 *
 * ## Durability and batching
 * Relaxed writes are queued and committed together, in call order (`IdbSession`); `publish` and
 * `flushLog` commit the queue and themselves in one strict transaction, and a strict
 * transaction always writes something (`flushLog` its marker), since an engine need not flush one
 * that changed nothing. `releaseData`, `truncateLog` and `resetLog` are barriers too (relaxed,
 * strict, strict): every transaction that touches the in-memory indexes runs on the one commit
 * chain, in call order. Range lists (a release of many extents) are driven iteratively
 * (`inOrder`), never one stack frame per range.
 *
 * ## Log records
 * The log's last record is kept in memory while it is shorter than `LOG_COALESCE_BYTES` (the
 * tail): an append that continues it is copied into it, and the next commit rewrites that one
 * record whole (a range delete of the old record and one put, no get). Records therefore number
 * about log bytes / 64 KiB however small the group commits; a commit rewrites at most 64 KiB.
 * A crash during a rewrite leaves the previous complete record (the transaction is atomic). The
 * tail and queued log copies are charged before allocation, until their last session/transaction
 * reference settles. A replaced tail stays charged while a transaction retains it.
 * `truncateLog` and `resetLog` move the logical end when called, in call order with appends, and
 * forget the tail; if their transaction then fails, the end goes back and the session fails (later
 * appends were placed after the new end). The platforms keep one write-ahead log per database and
 * commit in order, so a strict commit makes every earlier commit durable too (idb-like.ts).
 * Read-write transactions all include `meta`, so they run in call order.
 *
 * ## Epoch record
 * The tight40-byte MNE2 ArrayBuffer at meta["epoch"] contains epoch, monotonic generation
 * and pre-authority reader/writer floors. Acquisition compares the entire expected identity
 * atomically, then advances both counters. Bounded publication recovery advances generation
 * without changing the owner's epoch. Ordinary I/O checks epoch; publication checks full identity.
 * Missing identifies a fresh store; malformed/exhausted records refuse, never reset.
 */
import { estimatedRoom } from "./persistence.js";
import { followAbort } from "../signals.js";
import { validateStoreName } from "../store-name.js";
import { forRequest } from "../storage-errors.js";
import { DurableFormatError, ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import { checkLogHeaderSlots, inspectEvery } from "./durable-header.js";
import { upgradeNativeStoreOnOpen } from "./upgrade.js";
import { registerAccountingOpener, type StorageSessionAccounting } from "./session-accounting.js";
import {
  LOG_HEADER_SLOT_BYTES,
  METADATA_PAGE_BYTES,
  METADATA_SMALL_BYTES,
  type MetadataStore,
  type ReadDataOptions,
  OwnershipLostError,
  ReleaseUnsettledError,
  StorageUnresponsiveError,
  StoreClosedError,
  StoreQuotaError,
  StoreCorruptionError,
  type AcquireOptions,
  type AuditTurn,
  type DataRange,
  type OwnerLease,
  type RangeRead,
  type ReleaseReport,
  type ScratchSpace,
  type ScratchMetadata,
  type StorageBackend,
  type StorageObserver,
  type StoreSession,
  type WriteDataOptions,
} from "./contract.js";
import { type PublicationGate, type LockManagerLike } from "./fence.js";
import { contextLocks, requirePersistentLocks } from "../web-locks.js";
import { acquireNative, NativeAuthority } from "./native-fence.js";
import {
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
  encodeOwnerIdentity,
  storedIdentity,
  requireIdentity,
  withExclusiveDeleteLock,
  type DeleteLockManagerLike,
  type OwnerIdentity,
} from "./owner-identity.js";
import { ByteStore, inOrder } from "./idb-bytes.js";
import { indexedDbStores } from "./legacy-data.js";
import { SilenceWatch } from "../silence.js";
import type { ByteBudget, CacheMemory, EvictableCacheLike } from "./extents.js";
import { IdbMetadataCache, type MetadataCacheBacking } from "./idb-metadata-cache.js";
import { IdbScratchCache, idbScratchIoFloorBytesFor } from "./idb-scratch-cache.js";
import {
  IDB_STORES,
  idbLayout,
  indexedDbLayoutRefusal,
  type IdbDatabaseLike,
  type IdbTransactionLike,
} from "./idb-like.js";
import {
  chooseRoot,
  currentRootWriterVersion,
  decodeRootSlot,
  encodeRootSlot,
} from "./root-slot.js";
import { preparedRoot } from "./root-memory.js";

export interface IndexedDbBackendOptions {
  /**
   * Opens a connection to the database: called once per acquisition, which closes it at release
   * (an object returned more than once, to several acquisitions or backends, keeps one serialized
   * chain and is closed when its last acquisition releases).
   */
  readonly database: () => Promise<IdbDatabaseLike> | IdbDatabaseLike;
  /** The logical database name; native owner/gate lock names include its durable identity. */
  readonly name: string;
  /** Whose locks keep one owner at a time: `navigator.locks` unless given. */
  readonly locks?: LockManagerLike;
  /**
   * IndexedDB transaction durability for barrier writes (`publish`, `flushLog`, `truncateLog`,
   * `resetLog`). Defaults to `"strict"`. Non-barrier queued writes and scratch remain `"relaxed"`.
   */
  readonly durability?: "strict" | "relaxed";
  /** Queue relaxed writes into batches (the default); false commits each alone (benchmarks). */
  readonly batching?: boolean;
  /**
   * Run every transaction of the connection through one serialized chain (the default).
   * WebKit can leave IndexedDB blocked for the browser session when a worker dies with two
   * independent chains of transactions in flight; one chain avoids that. False runs independent
   * transactions concurrently (benchmarks).
   */
  readonly serializeTransactions?: boolean;
  /**
   * How long a lease release waits for in-flight transactions before aborting them. Default
   * 500 ms.
   */
  readonly releaseDrainMs?: number;
  /**
   * How long a release then waits for the transactions it aborted to end before giving up with
   * `ReleaseUnsettledError`. Default 1 second.
   */
  readonly releaseSettleMs?: number;
  /** Told about every transaction once created, and when it ends (test instrumentation). */
  readonly observe?: StorageObserver;
  /**
   * Charged with the retained log-tail buffer; data/log use lazy persisted index lookups, with
   * no resident record directory (idb-bytes.ts "Cost"). Released at close. The owner registers
   * it with the memory governor. None by default.
   */
  readonly memory?: CacheMemory;
  /** Register the bounded owner-private metadata cache with the governor. No cache without it. */
  readonly registerCache?: (cache: EvictableCacheLike) => CacheMemory;
}

/** Consecutive log appends in one batch are joined into records of up to this many bytes. */
export const LOG_COALESCE_BYTES = 64 * 1024;

/**
 * A release of more ranges than this is split into transactions of at most this many, with a task
 * between them so a large release does not monopolize the commit chain. Safe to split: released
 * space is free (no durable root, previous root or pin reaches it, and the caller reuses it only
 * once the release resolves), so a crash between chunks leaves some of it deleted and some not;
 * what remains only occupies free space until it is reused, and never a byte a root names.
 */
export const RELEASE_CHUNK = 1024;

/** Lets other tasks run (between chunks of a long release). */
const yieldTask = () =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, 0);
  });

/** `ranges` in consecutive chunks of at most `RELEASE_CHUNK`. */
function chunksOf<T>(ranges: readonly T[]): T[][] {
  const chunks: T[][] = [];
  for (let at = 0; at < ranges.length; at += RELEASE_CHUNK)
    chunks.push(ranges.slice(at, at + RELEASE_CHUNK));
  return chunks;
}

/** A copy the caller cannot change afterwards (it may reuse its buffer once a call resolves). */
const copyOf = (bytes: Uint8Array): Uint8Array => bytes.slice();

/**
 * Runs `body` in the lease's fenced read-write transaction and settles the byte stores' in-memory
 * indexes with it: kept when it commits, undone when it does not.
 */
async function transact(
  lease: IdbLease,
  spaces: readonly ByteStore[],
  durability: "strict" | "relaxed",
  body: (tx: IdbTransactionLike) => void,
  extra: readonly string[] = [],
  nativeSettled?: () => void,
): Promise<void> {
  const stores = [...spaces.flatMap((space) => [space.name, space.indexName]), ...extra];
  try {
    await lease.write(stores, durability, body, nativeSettled);
  } catch (error) {
    for (const space of spaces) space.rollback();
    throw error;
  }
  for (const space of spaces) space.commit();
}

/** How long a lease release waits for in-flight transactions before aborting them. */
export const IDB_CLOSE_DRAIN_MS = 500;

/**
 * How long a release waits, after aborting, for those transactions to end before giving up with
 * `ReleaseUnsettledError` so a missing terminal event cannot hold the lock indefinitely.
 */
export const IDB_ABORT_SETTLE_MS = 1_000;

const settle = () => undefined;

/** Resolves true when `work` settles within `ms`, false when the bound runs out first. */
async function within(work: Promise<unknown>, ms: number): Promise<boolean> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const settled = await Promise.race([
    work.then(() => true),
    new Promise<boolean>((resolve) => {
      timer = setTimeout(() => {
        resolve(false);
      }, ms);
    }),
  ]);
  clearTimeout(timer);
  return settled;
}

/**
 * What every tracker over one inner connection object shares: how many use it (it closes when the
 * last one closes) and, when serialized, the connection's one chain. An `options.database` that
 * hands several acquisitions, or several backends, the same object (tests do) still gets one chain
 * on it (a tracker's own chain let a stealing acquisition's fence start
 * beside its predecessor's transaction, two chains on one connection).
 */
interface SharedConnection {
  users: number;
  tail: Promise<void>;
}
const shared = new WeakMap<IdbDatabaseLike, SharedConnection>();

/** A transaction issued through a tracker. */
interface Issued {
  readonly stores: readonly string[];
  readonly mode: "readonly" | "readwrite";
  readonly durability: "strict" | "relaxed";
  /** The platform transaction, once created (its body ran). */
  tx: IdbTransactionLike | null;
  /** Ends the caller's promise when the release gives up on the transaction. */
  giveUp: (error: Error) => void;
  /** Reports the end of the platform transaction to the observer. */
  ended: () => void;
  /** Tells its owner once that the platform is done with it, or was given up. */
  nativeSettled: () => void;
}

/**
 * One acquisition's connection (a stolen lease's release closed the
 * connection its successor shared), tracking every transaction so a release can settle them
 * before closing it (`drainAndClose`).
 *
 * WebKit (Playwright's 26.5) leaves IndexedDB blocked for the browser session when a worker is
 * terminated with transactions of two independent chains in flight on its connection (12.5% of
 * such kills in a plain-IndexedDB repro); closing the connection immediately before the kill does
 * not prevent it, letting the in-flight transactions finish first does (0 of 40). So a release
 * waits for them, aborts any still running when the wait runs out and waits for their abort
 * events, then closes: the lock is released only after. The owner
 * awaits `lease.release()` before it terminates its worker.
 *
 * WebKit can also stop answering while the database is open: transactions neither complete nor
 * abort any more. A `SilenceWatch` notices it, and the connection is released as above, except
 * that everything waiting on it, and every later transaction, fails with
 * `StorageUnresponsiveError`. A transaction that ends after all is harmless: it was created before
 * the next owner's epoch, whose read-write transaction the platform runs after it, and its callbacks
 * do nothing any more.
 *
 * Admission, cancellation and accounting are per tracker (releasing one acquisition never cancels
 * another's work); the chain is per inner connection object (`SharedConnection`).
 */
class TrackedConnection implements IdbDatabaseLike {
  readonly #inner: IdbDatabaseLike;
  readonly #shared: SharedConnection;
  readonly #serialize: boolean;
  readonly #observe: StorageObserver | null;
  readonly #settleMs: number;
  /** Issued and not settled. */
  readonly #inFlight = new Map<Promise<void>, Issued>();
  #closing = false;
  #innerClosed = false;
  #released: Promise<ReleaseReport> | null = null;
  /** Set when a release stopped waiting: transactions still running abort with it. */
  #stopped: Error | null = null;
  /** Transactions that ended with `#stopped` (aborted, or refused before they began). */
  #aborted = 0;
  /** Why it was released, when storage stopped answering: later transactions fail with it too. */
  #silent: StorageUnresponsiveError | null = null;
  readonly #watch = new SilenceWatch((silentMs) => {
    this.#giveUp(new StorageUnresponsiveError(silentMs));
  });
  #reportSilent!: (error: StorageUnresponsiveError) => void;
  /** Resolves once storage stopped answering and everything that waited for it has failed. */
  readonly unresponsive = new Promise<StorageUnresponsiveError>((resolve) => {
    this.#reportSilent = resolve;
  });

  constructor(
    inner: IdbDatabaseLike,
    serialize: boolean,
    observe: StorageObserver | null,
    /** As `drainAndClose`'s, for the release that silent storage starts. */
    settleMs: number,
  ) {
    this.#inner = inner;
    this.#settleMs = settleMs;
    this.#serialize = serialize;
    this.#observe = observe;
    let entry = shared.get(inner);
    if (entry === undefined) {
      entry = { users: 0, tail: Promise.resolve() };
      shared.set(inner, entry);
    }
    entry.users += 1;
    this.#shared = entry;
  }

  transaction(
    stores: readonly string[],
    mode: "readonly" | "readwrite",
    durability: "strict" | "relaxed",
    body: (tx: IdbTransactionLike) => void,
    nativeSettled?: () => void,
  ): Promise<void> {
    if (this.#closing) {
      nativeSettled?.();
      return Promise.reject(this.#silent ?? new StoreClosedError("The connection is closing"));
    }
    const issued: Issued = {
      stores,
      mode,
      durability,
      tx: null,
      giveUp: settle,
      ended: settle,
      nativeSettled: () => {
        const settled = nativeSettled;
        nativeSettled = undefined;
        settled?.();
      },
    };
    /** The platform got it, so it is watched until it settles or is given up. */
    let asked = false;
    const start = (): Promise<void> => {
      // Queued behind the chain when the release stopped waiting: never created.
      if (this.#stopped !== null) {
        body = settle;
        issued.nativeSettled();
        return Promise.reject(this.#stopped);
      }
      let created: Promise<void>;
      asked = true;
      this.#watch.start();
      try {
        created = this.#inner.transaction(stores, mode, durability, (tx) => {
          issued.tx = tx;
          tx.onProgress?.(this.#watch.heard);
          if (this.#observe !== null)
            issued.ended = this.#observe({
              target: stores.filter((store) => store !== "meta").join("+") || "meta",
              op: `${mode}/${durability}`,
            });
          if (this.#stopped !== null) tx.abort(this.#stopped);
          else body(tx);
        });
      } catch (error) {
        body = settle;
        issued.nativeSettled();
        throw error;
      }
      // The platform's own end (complete or abort), even after a release gave up on it.
      if (this.#observe !== null || nativeSettled !== undefined) {
        const ended = () => {
          try {
            issued.ended();
          } finally {
            issued.nativeSettled();
          }
        };
        created.then(ended, ended);
      }
      return created;
    };
    const run = new Promise<void>((resolve, reject) => {
      issued.giveUp = reject;
      // One chain per connection: data, log, spill and fence transactions alike, of every
      // acquisition using this connection object, wait for the previous one to settle.
      (this.#serialize ? this.#shared.tail.then(start) : start()).then(resolve, reject);
    });
    if (this.#serialize) this.#shared.tail = run.then(settle, settle);
    this.#inFlight.set(run, issued);
    const settled = () => {
      this.#inFlight.delete(run);
      if (asked) this.#watch.end();
    };
    run.then(settled, (error: unknown) => {
      settled();
      if (error !== null && error === this.#stopped) this.#aborted += 1;
    });
    return run;
  }

  /** Closes at once (a fence that was opened but not handed out has nothing in flight). */
  close(): void {
    this.#closing = true;
    this.#closeInner();
  }

  /** Storage stopped answering: a release that begins with the abort (one under way goes on). */
  #giveUp(silent: StorageUnresponsiveError): void {
    if (this.#released !== null) return;
    this.#silent = silent;
    const done = () => {
      this.#reportSilent(silent);
    };
    this.#released = this.#drainAndClose(0, this.#settleMs);
    this.#released.then(done, done);
  }

  /**
   * Starts no new transaction and waits up to `drainMs` for those issued. If some are left, aborts
   * those the platform created and refuses those it did not (both with `StoreClosedError`), and
   * waits up to `settleMs` for the created ones to end. Then closes. If some never ended, their operations and this call
   * reject with `ReleaseUnsettledError` (the close is still requested). Idempotent: every call
   * gets the first call's outcome.
   */
  drainAndClose(drainMs: number, settleMs: number): Promise<ReleaseReport> {
    return (this.#released ??= this.#drainAndClose(drainMs, settleMs));
  }

  async #drainAndClose(drainMs: number, settleMs: number): Promise<ReleaseReport> {
    const started = Date.now();
    this.#closing = true;
    const runs = [...this.#inFlight.keys()];
    const settled = Promise.allSettled(runs);
    const silent = this.#silent;
    if (silent !== null || !(await within(settled, drainMs))) {
      this.#stopped =
        silent ?? new StoreClosedError("The lease was released before the transaction finished");
      for (const issued of this.#inFlight.values())
        if (issued.tx !== null) issued.tx.abort(this.#stopped);
        // Never created (queued behind the chain, possibly behind a transaction that will not
        // end): its outcome is known, so refuse it now. If the platform was asked for it, its body
        // aborts itself when it runs. On silent storage it fails with the others.
        else if (silent === null) issued.giveUp(this.#stopped);
      // The platform fires a terminal event (complete or abort) for every transaction it created;
      // one that was already committing completes and counts as drained.
      if (!(await within(settled, settleMs))) {
        const waiting = [...this.#inFlight.values()];
        // The outcome of those the platform created is unknown.
        const left = waiting.filter(({ tx }) => tx !== null);
        const error = new ReleaseUnsettledError(
          {
            drained: runs.length - this.#aborted - waiting.length,
            aborted: this.#aborted + waiting.length - left.length,
            unsettled: left.length,
            transactions: left.map(({ stores, mode, durability }) => ({
              stores,
              mode,
              durability,
            })),
            waitedMs: Date.now() - started,
          },
          silent === null ? undefined : { cause: silent },
        );
        // Never acknowledged, never reported as aborted. Their buffers stay charged until the
        // platform ends them; on silent storage that may be never, and nothing may wait for it.
        for (const issued of waiting) {
          issued.giveUp(silent ?? error);
          if (silent !== null) issued.nativeSettled();
        }
        this.#closeInner();
        throw error;
      }
    }
    this.#closeInner();
    return { drained: runs.length - this.#aborted, aborted: this.#aborted };
  }

  #closeInner(): void {
    if (this.#innerClosed) return;
    this.#innerClosed = true;
    this.#watch.stop();
    this.#shared.users -= 1;
    if (this.#shared.users === 0) {
      shared.delete(this.#inner);
      this.#inner.close();
    }
  }
}

class IdbLease implements OwnerLease {
  readonly epoch: number;
  readonly database: TrackedConnection;
  readonly #lock: NativeAuthority;
  /** The lease's loss, handed to the backend's caller (its `signal`): a plain signal, which the
   * engine follows through its owned signal (an owned one let a
   * forwarding backend's listener and the engine's share a target). */
  readonly #lost = new AbortController();
  /** Removes the lock's loss listener on a voluntary release (`followAbort`). */
  #unwatch: () => void = () => undefined;

  readonly #closeConnection: () => Promise<ReleaseReport>;
  /**
   * Whether its sessions committed bytes of the log or its headers after their newest strict
   * commit, which stores every commit before it. Other owners left none: taking the epoch is a
   * strict commit.
   */
  logUnsettled = false;
  #metadataCache: IdbMetadataCache | null = null;
  #metadataUsers = 0;
  registerCache: ((cache: EvictableCacheLike) => CacheMemory) | null = null;

  metadataCache(register: (cache: EvictableCacheLike) => CacheMemory): IdbMetadataCache {
    this.guard();
    this.#metadataCache ??= new IdbMetadataCache(
      new IdbMetadata(this, () => undefined),
      register,
      () => this.guard(),
      this.signal,
    );
    this.#metadataUsers++;
    return this.#metadataCache;
  }
  async releaseMetadataCache(cache: IdbMetadataCache): Promise<void> {
    this.#metadataUsers--;
    if (this.#metadataUsers === 0) await cache.idle();
    else await cache.settled();
  }

  constructor(
    lock: NativeAuthority,
    database: TrackedConnection,
    epoch: number,
    closeConnection: () => Promise<ReleaseReport>,
    /** The durable versions the in-lock header checks read: the open-time upgrade starts here. */
    readonly formatState: { readonly root: number; readonly barrier: number },
  ) {
    this.#lock = lock;
    this.database = database;
    this.epoch = epoch;
    this.#closeConnection = closeConnection;
    if (lock.lost.aborted) this.lose();
    else
      this.#unwatch = followAbort(lock.lost, () => {
        this.lose();
      });
  }

  get signal(): AbortSignal {
    return this.#lost.signal;
  }

  onUnresponsive(listener: (error: StorageUnresponsiveError) => void): void {
    void this.database.unresponsive.then(listener);
  }

  lose(): void {
    if (!this.#lost.signal.aborted) this.#lost.abort(new OwnershipLostError(this.epoch));
  }

  guard(): void {
    if (this.#lost.signal.aborted) throw new OwnershipLostError(this.epoch);
  }

  /**
   * One read-write transaction over `stores` (plus `meta`) whose body runs only if the durable
   * epoch is still this lease's: the fence, checked inside the transaction that applies the effect.
   */
  write(
    stores: readonly string[],
    durability: "strict" | "relaxed",
    body: (tx: IdbTransactionLike) => void,
    nativeSettled?: () => void,
  ): Promise<void> {
    try {
      this.guard();
    } catch (error) {
      nativeSettled?.();
      throw error;
    }
    return this.database.transaction(
      [...new Set([...stores, "meta"])],
      "readwrite",
      durability,
      (tx) => {
        tx.store("meta").get("epoch", (stored) => {
          if (storedIdentity(stored).epoch !== this.epoch) {
            this.lose();
            tx.abort(new OwnershipLostError(this.epoch));
            return;
          }
          if (stores.includes("roots"))
            requireIdentity(storedIdentity(stored), this.#lock.identity);
          body(tx);
        });
      },
      nativeSettled,
    );
  }

  /**
   * Notes a commit of a session that succeeded; `log` if it wrote the log or its headers. One that
   * was refused is not noted: it left nothing, and a full disk could refuse the flush too, and the
   * open with it. Data does not count either: only a root, stored strictly, makes an open read it.
   */
  committed(durability: "strict" | "relaxed", log: boolean): void {
    if (durability === "strict") this.logUnsettled = false;
    else if (log) this.logUnsettled = true;
  }

  publication(): PublicationGate {
    return this.#lock.publication(
      async (expected, next) => {
        await replaceIdentity(this.database, expected, next);
      },
      // The strict root transaction performs the full identity comparison atomically with
      // publication. A separate readonly transaction would add I/O without fencing the write.
      async () => undefined,
    );
  }

  /**
   * One read-only transaction over `stores` (plus `meta`) whose body runs only if the durable epoch
   * is still this lease's: a fenced owner's reads reject with `OwnershipLostError`.
   */
  read(
    stores: readonly string[],
    body: (tx: IdbTransactionLike) => void,
    nativeSettled?: () => void,
  ): Promise<void> {
    try {
      this.guard();
    } catch (error) {
      nativeSettled?.();
      throw error;
    }
    return this.database.transaction(
      [...new Set([...stores, "meta"])],
      "readonly",
      "relaxed",
      (tx) => {
        tx.store("meta").get("epoch", (stored) => {
          if (storedIdentity(stored).epoch !== this.epoch) {
            this.lose();
            tx.abort(new OwnershipLostError(this.epoch));
            return;
          }
          body(tx);
        });
      },
      nativeSettled,
    );
  }

  /**
   * Fences this lease, settles its connection's transactions (they finish within
   * `releaseDrainMs`, or are aborted), closes the connection, then releases the lock (see
   * `TrackedConnection`). An aborted strict commit rejects with `StoreClosedError`: not durable.
   * If aborted transactions never end (`releaseSettleMs`), the lock is still released and this
   * rejects with `ReleaseUnsettledError`.
   */
  async release(): Promise<ReleaseReport> {
    this.#unwatch();
    this.lose();
    try {
      return await this.#closeConnection();
    } finally {
      this.#lock.release();
    }
  }
}

/** One queued relaxed write: issues its requests, then calls `next` (so writes keep their order). */
type QueuedWrite = (tx: IdbTransactionLike, next: () => void) => void;

type QueuedOp =
  | {
      readonly kind: "write";
      readonly space: ByteStore;
      readonly offset: number;
      readonly bytes: Uint8Array;
    }
  | { readonly kind: "custom"; readonly run: QueuedWrite };

/**
 * Runs queued operations in call order, grouping contiguous runs of pairwise-disjoint byte-space
 * writes to the same `ByteStore` so their lazy overlap probes run in one round-trip.
 */
function runQueuedOps(tx: IdbTransactionLike, ops: readonly QueuedOp[]): void {
  const steps: QueuedWrite[] = [];
  for (let at = 0; at < ops.length;) {
    const first = ops[at];
    if (first === undefined) break;
    if (first.kind === "custom") {
      steps.push(first.run);
      at += 1;
      continue;
    }
    const space = first.space;
    const run: Array<{ readonly offset: number; readonly bytes: Uint8Array }> = [first];
    const starts: number[] = [first.offset];
    const ends: number[] = [first.offset + first.bytes.length];
    at += 1;
    for (; at < ops.length; at++) {
      const candidate = ops[at];
      if (candidate?.kind !== "write" || candidate.space !== space) break;
      const start = candidate.offset;
      const end = start + candidate.bytes.length;
      const lastEnd = ends[ends.length - 1] ?? 0;
      if (start >= lastEnd) {
        starts.push(start);
        ends.push(end);
        run.push(candidate);
        continue;
      }
      // Binary search for the first interval starting at or after `start`.
      let low = 0;
      let high = starts.length;
      while (low < high) {
        const mid = (low + high) >>> 1;
        if ((starts[mid] ?? 0) < start) low = mid + 1;
        else high = mid;
      }
      if (
        (low > 0 && (ends[low - 1] ?? 0) > start) ||
        (low < starts.length && (starts[low] ?? 0) < end)
      )
        break;
      starts.splice(low, 0, start);
      ends.splice(low, 0, end);
      run.push(candidate);
    }
    if (run.length === 1) {
      steps.push((innerTx, done) => {
        space.write(innerTx, first.offset, first.bytes, done);
      });
    } else {
      steps.push((innerTx, done) => {
        space.writeDisjoint(innerTx, run, done);
      });
    }
  }
  inOrder(
    steps.length,
    (index, done) => {
      steps[index]?.(tx, done);
    },
    () => undefined,
  );
}

/** A write that ends a batch: committed after everything queued, in the same transaction. */
interface Barrier {
  readonly durability: "strict" | "relaxed";
  readonly spaces: readonly ByteStore[];
  readonly extra: readonly string[];
  readonly write: QueuedWrite;
  /** Wait only after this barrier has captured its preceding writes and commit-chain place. */
  readonly publication?: PublicationGate;
  /** It names a root, or empties the log a root replaced: never once space was refused. */
  readonly roots?: boolean;
  /** It cuts the log to a known end, so it runs, and the session goes on, after refused space. */
  readonly revives?: boolean;
}

/** The log's last record while it is under `LOG_COALESCE_BYTES`, with its bytes. */
interface LogTail {
  readonly offset: number;
  readonly buffer: Uint8Array;
  length: number;
  /** The batch whose queue holds its rewrite (later appends in that batch just extend it). */
  queued: number;
  references: number;
  readonly release: () => void;
}

/** A batch of relaxed writes is committed once it holds this many bytes or operations. */
export const IDB_BATCH_BYTES = 4 * 1024 * 1024;
export const IDB_BATCH_OPERATIONS = 256;

/**
 * The session. Relaxed writes (`writeData`, `appendLog`, `writeLogHeader`) are queued and committed
 * together, in call order, in one transaction: at the next macrotask,
 * when the batch reaches `IDB_BATCH_BYTES` or `IDB_BATCH_OPERATIONS` (then the call waits for it:
 * backpressure), before any read, and inside the same transaction as a barrier (`publish`,
 * `flushLog`), so a barrier commits everything queued before it, atomically and in order. A
 * queued write's failure (quota, a moved epoch) fails the session: every later mutation rejects
 * with it, and nothing of the batch applied; reads go on. Releases, truncation and reset are
 * barriers on the same chain. Owned log buffers, including tails and batches in flight, total at
 * most 4 MiB. At that limit or on refused copy admission, append borrows the caller's input and
 * waits for settlement; the caller retains its charge. Other write queues keep their own rules.
 */
class IdbSession implements StoreSession {
  readonly rootWriterToken = {};
  readonly epoch: number;
  /** Relaxed writes are queued until their batch commits (`transfer` saves the copy). */
  readonly keepsWrites = true;
  /** Interior `releaseData` deletes records and returns quota to IndexedDB. */
  readonly reclaimsInterior = true;
  readonly #lease: IdbLease;
  readonly #data: ByteStore;
  readonly #log: ByteStore;
  readonly #batching: boolean;
  readonly #durability: "strict" | "relaxed";
  /** The data length including queued writes. */
  /**
   * The ends of data writes not yet committed: queued, and per batch in flight. The data length is
   * the stored end or any of these (a release may shrink the stored end meanwhile).
   */
  #queuedDataEnd = 0;
  readonly #pendingDataEnds = new Set<{ readonly end: number }>();
  #logLength: number;
  #closed = false;
  #closing: Promise<void> | null = null;
  #queue: QueuedOp[] = [];
  #queuedSpaces = new Set<ByteStore>();
  #queuedExtra = new Set<string>();
  #queuedBytes = 0;
  #scheduled = false;
  #drainQueued = false;
  #inFlight = 0;
  /** Counts drained batches (`LogTail.queued`). */
  #batch = 0;
  #logTail: LogTail | null = null;
  readonly #memory: CacheMemory | null;
  #logOwnedBytes = 0;
  #queuedLogReleases: Array<() => void> = [];
  /** Every commit runs after the previous one (call order). */
  #committing: Promise<void> = Promise.resolve();
  #failure: Error | null = null;
  /**
   * Set by the first batch the browser refused for space. The batch was one transaction, so none
   * of it applied, data writes acknowledged to their writers included: no root may be published
   * through this session again, and a read of those ranges is refused. The log's outcome is known,
   * so `truncateLog` makes the log usable again (contract.ts "Refused space").
   */
  #refused: StoreQuotaError | null = null;
  /** The data ranges of the batch being queued, and those of refused batches. */
  #queuedRanges: DataRange[] = [];
  readonly #lostRanges: DataRange[] = [];

  constructor(
    lease: IdbLease,
    data: ByteStore,
    log: ByteStore,
    batching: boolean,
    durability: "strict" | "relaxed",
    memory: CacheMemory | null,
    readonly registerMetadataCache: ((cache: EvictableCacheLike) => CacheMemory) | null,
    readonly publication: PublicationGate,
  ) {
    this.#lease = lease;
    this.epoch = lease.epoch;
    this.#data = data;
    this.#log = log;
    this.#batching = batching;
    this.#durability = durability;
    this.#logLength = log.end;
    this.#memory = memory;
  }

  /** Reserve before copying; refusal uses the caller's buffer until settlement. */
  #reserveLog(bytes: number): (() => void) | null {
    if (
      this.#logOwnedBytes + bytes > IDB_BATCH_BYTES ||
      (this.#memory !== null && !this.#memory.charge(bytes))
    )
      return null;
    this.#logOwnedBytes += bytes;
    let held = true;
    return () => {
      if (!held) return;
      held = false;
      this.#logOwnedBytes -= bytes;
      this.#memory?.release(bytes);
    };
  }

  #releaseTail(tail: LogTail): void {
    tail.references -= 1;
    if (tail.references === 0) tail.release();
  }

  #setTail(tail: LogTail | null): void {
    const previous = this.#logTail;
    this.#logTail = tail;
    if (previous !== null) this.#releaseTail(previous);
  }

  async #queueTail(tail: LogTail, bytes: number): Promise<void> {
    tail.references += 1; // the transaction owns this reference, even after replacement/reset
    await this.#enqueue([this.#log], [], bytes, this.#rewrite(tail), () => this.#releaseTail(tail));
  }

  #live(): void {
    if (this.#closed) throw new StoreClosedError();
  }

  /** Mutations also refuse once a batch failed (reads go on: the extent space still reads). */
  #mutable(): void {
    this.#live();
    if (this.#failure !== null) throw this.#failure;
  }

  /**
   * Commits what is queued, unless a running transaction's end or `close` will. After a failed
   * batch this stores nothing: `#commit` then records the ranges as lost and returns the memory.
   */
  #drain(): void {
    if (this.#queue.length > 0 && this.#inFlight === 0 && !this.#closed)
      this.#commit().catch(() => undefined);
  }

  #drainPending(): void {
    if (this.#drainQueued || this.#inFlight > 0 || this.#closed) return;
    this.#drainQueued = true;
    queueMicrotask(() => {
      this.#drainQueued = false;
      this.#drain();
    });
  }

  /** Queues a relaxed write; waits only when the batch is full (or batching is off). */
  async #enqueue(
    spaces: readonly ByteStore[],
    extra: readonly string[],
    bytes: number,
    write: QueuedWrite | QueuedOp,
    releaseLog?: () => void,
  ): Promise<void> {
    try {
      this.#mutable();
      this.#lease.guard();
    } catch (error) {
      releaseLog?.();
      throw error;
    }
    this.#queue.push(typeof write === "function" ? { kind: "custom", run: write } : write);
    if (releaseLog !== undefined) this.#queuedLogReleases.push(releaseLog);
    for (const space of spaces) this.#queuedSpaces.add(space);
    for (const store of extra) this.#queuedExtra.add(store);
    this.#queuedBytes += bytes;
    if (
      !this.#batching ||
      this.#queuedBytes >= IDB_BATCH_BYTES ||
      this.#queue.length >= IDB_BATCH_OPERATIONS
    ) {
      await this.#commit();
      return;
    }
    // While a commit transaction is already running on the serialized chain, keep coalescing
    // relaxed writes into `#queue` and drain them together once the active transaction finishes.
    if (this.#inFlight === 0 && !this.#scheduled && !this.#drainQueued) {
      this.#scheduled = true;
      setTimeout(() => {
        this.#scheduled = false;
        this.#drain();
      }, 0);
    }
  }

  /**
   * Commits everything queued, with `barrier` last in the same transaction when given (its
   * durability then applies). Resolves when that transaction completes.
   */
  #commit(barrier: Barrier | null = null): Promise<void> {
    const writes = this.#queue;
    const releaseLogs = this.#queuedLogReleases;
    this.#queuedLogReleases = [];
    const spaces = [...new Set([...this.#queuedSpaces, ...(barrier?.spaces ?? [])])];
    const extra = [...this.#queuedExtra, ...(barrier?.extra ?? [])];
    this.#queue = [];
    this.#queuedSpaces = new Set();
    this.#queuedExtra = new Set();
    this.#queuedBytes = 0;
    this.#batch += 1;
    const ranges = this.#queuedRanges;
    this.#queuedRanges = [];
    const pending = { end: this.#queuedDataEnd };
    this.#queuedDataEnd = 0;
    this.#pendingDataEnds.add(pending);
    const all: QueuedOp[] =
      barrier === null ? writes : [...writes, { kind: "custom", run: barrier.write }];
    const hasWork = all.length > 0;
    if (hasWork) this.#inFlight += 1;
    const run = this.#committing.then(async () => {
      if (barrier?.revives === true && this.#refused !== null) {
        // It must need no space (contract.ts "Refused space"), and writes queued before it do.
        // Like the refused batch they are lost: nothing may count on them any more.
        this.#lose(ranges);
        all.splice(0, all.length, { kind: "custom", run: barrier.write });
        if (this.#failure === this.#refused) this.#failure = null;
      }
      if (this.#failure !== null) {
        this.#lose(ranges);
        throw this.#failure;
      }
      if (barrier?.roots === true && this.#refused !== null) throw this.#refused;
      if (all.length === 0) return;
      try {
        const durability = barrier?.durability ?? "relaxed";
        const commit = async () => {
          await transact(
            this.#lease,
            spaces,
            durability,
            (tx) => {
              runQueuedOps(tx, all);
            },
            extra,
          );
          this.#lease.committed(durability, spaces.includes(this.#log) || extra.includes("meta"));
        };
        if (barrier?.publication === undefined) await commit();
        else await barrier.publication(commit);
      } catch (error) {
        if (error instanceof StoreQuotaError) this.#refused ??= error;
        this.#lose(ranges);
        this.#failure ??=
          error instanceof StoreQuotaError
            ? this.#refused
            : error instanceof Error
              ? error
              : new Error(String(error));
        throw this.#failure ?? error;
      }
    });
    const completed = run.finally(() => {
      // Clear references before returning their charges, on success and every failure path.
      all.length = 0;
      writes.length = 0;
      for (const release of releaseLogs) release();
      releaseLogs.length = 0;
      if (hasWork) {
        this.#inFlight -= 1;
        if (this.#inFlight === 0 && this.#queue.length > 0) this.#drainPending();
      }
    });
    const settled = completed.catch(() => undefined);
    void settled.then(() => this.#pendingDataEnds.delete(pending));
    this.#committing = settled;
    return completed;
  }

  /**
   * A read: everything queued, and every mutation called before it, commits first, so it sees
   * every earlier write; its transaction checks the epoch (`IdbLease.read`). `data` names the data
   * ranges it reads: refused once the commit it waited for lost them.
   */
  async #read(
    stores: readonly string[],
    body: (tx: IdbTransactionLike) => void,
    data: ReadonlyArray<{ readonly offset: number; readonly length: number }> = [],
  ): Promise<void> {
    this.#live();
    const failed = this.#failure !== null;
    await this.#commit().catch((error: unknown) => {
      // Refused space loses only what was still queued; what is stored stays readable.
      if (!failed && !(error instanceof StoreQuotaError)) throw error;
    });
    for (const { offset, length } of data) this.#checkLost(offset, length);
    await this.#lease.read(stores, body);
  }

  /** Records what a failed batch held, once: a probe for room asks for the same range each time. */
  #lose(ranges: readonly DataRange[]): void {
    for (const range of ranges)
      if (
        !this.#lostRanges.some(
          (lost) =>
            lost.offset <= range.offset && range.offset + range.length <= lost.offset + lost.length,
        )
      )
        this.#lostRanges.push(range);
  }

  /** Refuses a read of bytes a refused batch held: they were never stored. */
  #checkLost(offset: number, length: number): void {
    if (this.#refused === null) return;
    for (const lost of this.#lostRanges)
      if (offset < lost.offset + lost.length && lost.offset < offset + length) throw this.#refused;
  }

  async #slots(): Promise<ReturnType<typeof chooseRoot>> {
    const records: [unknown, unknown] = [undefined, undefined];
    await this.#read(["roots"], (tx) => {
      const roots = tx.store("roots");
      roots.get("slot-0", (first) => {
        records[0] = first;
      });
      roots.get("slot-1", (second) => {
        records[1] = second;
      });
    });
    return chooseRootRecords(records[0], records[1]);
  }

  async readRoot(): Promise<Uint8Array | null> {
    return (await this.#slots()).current?.root ?? null;
  }

  async readRootSlot(slot: 0 | 1): Promise<Uint8Array | null> {
    let bytes: Uint8Array | null = null;
    await this.#read(["roots"], (tx) => {
      const roots = tx.store("roots");
      roots.get(`slot-${String(slot)}`, (value) => {
        const current = slotBytes(value);
        if (current !== null && current.length > ROOT_SLOT_MAX_BYTES) {
          // An oversized torn slot falls back to an intact sibling; if both are unusable, refuse.
          roots.get(`slot-${String(slot === 0 ? 1 : 0)}`, (sibling) => {
            const other = slotBytes(sibling);
            if (
              other === null ||
              other.length > ROOT_SLOT_MAX_BYTES ||
              decodeRootSlot(other, true) === null
            )
              throw new StoreCorruptionError("Root slot exceeds 1 MiB payload");
            bytes = null;
          });
          return;
        }
        bytes = current;
      });
    });
    return bytes;
  }

  async readPreviousRoot(): Promise<Uint8Array | null> {
    return (await this.#slots()).previous?.root ?? null;
  }

  #metadata: MetadataStore | null = null;
  #metadataCache: IdbMetadataCache | null = null;
  metadata(): MetadataStore {
    this.#live();
    if (this.#metadata === null) {
      if (this.registerMetadataCache === null)
        this.#metadata = new IdbMetadata(this.#lease, () => this.#live());
      else {
        const cache = this.#lease.metadataCache(this.registerMetadataCache);
        this.#metadataCache = cache;
        const check = () => {
          this.#live();
          this.#lease.guard();
        };
        this.#metadata = {
          read: async (page, target) => {
            check();
            await cache.read(page, target);
          },
          write: async (page, bytes) => {
            check();
            await cache.write(page, bytes);
          },
          reset: async () => {
            check();
            await cache.reset();
          },
        };
      }
    }
    return this.#metadata;
  }

  /** Guarantee 1: every queued write, then the root, in one strict transaction. */
  async publish(root: Uint8Array): Promise<void> {
    return this.#publish(root);
  }

  async #publish(root: Uint8Array): Promise<void> {
    this.#mutable();
    this.#lease.guard();
    const prepared = preparedRoot(this, root);
    if (prepared !== undefined) {
      await this.#commit({
        durability: this.#durability,
        spaces: [],
        extra: ["roots"],
        publication: this.publication,
        roots: true,
        write: (tx, next) => {
          tx.store("roots").put(`slot-${String(prepared.slot)}`, prepared.frame.slotBytes.buffer);
          next();
        },
      });
      return;
    }
    const copy = root.slice();
    await this.#commit({
      durability: this.#durability,
      spaces: [],
      extra: ["roots"],
      publication: this.publication,
      roots: true,
      write: (tx, next) => {
        const roots = tx.store("roots");
        roots.get("slot-0", (first) => {
          roots.get("slot-1", (second) => {
            const { nextSlot, nextSequence } = chooseRoot(slotBytes(first), slotBytes(second));
            roots.put(`slot-${String(nextSlot)}`, encodeRootSlot(nextSequence, copy).buffer);
            next();
          });
        });
      },
    });
  }

  async writeData(offset: number, bytes: Uint8Array, options?: WriteDataOptions): Promise<void> {
    this.#mutable();
    if (offset % 4096 !== 0 || offset < 0) throw new RangeError("Unaligned data extent");
    if (bytes.length === 0) return;
    // A transferred standalone buffer is the caller's no longer: queue it as it is (no copy).
    const whole = bytes.byteOffset === 0 && bytes.byteLength === bytes.buffer.byteLength;
    const copy = options?.transfer === true && whole ? bytes : copyOf(bytes);
    this.#queuedDataEnd = Math.max(this.#queuedDataEnd, offset + bytes.length);
    this.#queuedRanges.push({ offset, length: bytes.length });
    // Keep one ByteStore write per extent allocation so per-extent record keys remain intact for
    // interior crash-orphan reclamation; `#enqueue` still batches contiguous writes into one tx.
    await this.#enqueue([this.#data], [], copy.length, {
      kind: "write",
      space: this.#data,
      offset,
      bytes: copy,
    });
  }

  #currentDataLength(): number {
    let length = Math.max(this.#data.end, this.#queuedDataEnd);
    for (const { end } of this.#pendingDataEnds) length = Math.max(length, end);
    return length;
  }

  #checkData(offset: number, length: number): void {
    this.#checkLost(offset, length); // First: a lost end no longer counts for the length.
    if (offset < 0 || length < 0 || offset + length > this.#currentDataLength())
      throw new StoreCorruptionError("Read outside the data space");
  }

  async readData(ranges: readonly DataRange[]): Promise<Uint8Array[]> {
    this.#live();
    for (const { offset, length } of ranges) this.#checkData(offset, length);
    const results = ranges.map(({ length }) => new Uint8Array(length));
    await this.#read(
      [this.#data.name, this.#data.indexName],
      (tx) => {
        ranges.forEach(({ offset }, index) => {
          this.#data.read(tx, offset, results[index] ?? new Uint8Array(0), () => undefined);
        });
      },
      ranges,
    );
    return results;
  }

  async readDataInto(offset: number, target: Uint8Array, options?: ReadDataOptions): Promise<void> {
    this.#live();
    this.#checkData(offset, target.length);
    await this.#read(
      [this.#data.name, this.#data.indexName],
      (tx) => {
        this.#data.read(tx, offset, target, () => undefined, options?.serialRecords === true);
      },
      [{ offset, length: target.length }],
    );
  }

  async readDataRanges(reads: readonly RangeRead[]): Promise<void> {
    this.#live();
    for (const { offset, target } of reads) this.#checkData(offset, target.length);
    await this.#read(
      [this.#data.name, this.#data.indexName],
      (tx) => {
        this.#data.readMany(tx, reads);
      },
      reads.map(({ offset, target }) => ({ offset, length: target.length })),
    );
  }

  /**
   * Deletes the ranges' records (trimming straddlers) on the commit chain. Releasing the tail
   * shrinks the data length, but never below a write still queued or in flight.
   */
  async releaseData(ranges: readonly DataRange[]): Promise<void> {
    this.#mutable();
    this.#lease.guard();
    // Every chunk joins the commit chain now, in call order; a task runs between chunks.
    const runs = chunksOf(ranges.map(({ offset, length }) => ({ offset, length }))).map(
      (chunk, index) => {
        if (index > 0) this.#committing = this.#committing.then(yieldTask);
        return this.#commit({
          durability: "relaxed",
          spaces: [this.#data],
          extra: [],
          write: (tx, done) => {
            const nonEmpty = chunk.filter((range) => range.length > 0);
            if (nonEmpty.length > 1) {
              const sorted = [...nonEmpty].sort((a, b) => a.offset - b.offset);
              let disjoint = true;
              for (let i = 1; i < sorted.length; i++) {
                const prev = sorted[i - 1];
                const cur = sorted[i];
                if (
                  prev !== undefined &&
                  cur !== undefined &&
                  cur.offset < prev.offset + prev.length
                ) {
                  disjoint = false;
                  break;
                }
              }
              if (disjoint) {
                this.#data.clearDisjoint(tx, sorted, done);
                return;
              }
            }
            inOrder(
              nonEmpty.length,
              (at, next) => {
                const range = nonEmpty[at];
                if (range === undefined) next();
                else this.#data.clear(tx, range.offset, range.offset + range.length, next);
              },
              done,
            );
          },
        });
      },
    );
    await Promise.all(runs);
  }

  /** Whole physical record/index checks are explicit, fenced, and never silently omitted. */
  async audit(signal?: AbortSignal, turn?: AuditTurn): Promise<void> {
    this.#live();
    signal?.throwIfAborted();
    if (this.#failure === null) await this.#commit();
    const db: IdbDatabaseLike = {
      close: () => undefined,
      transaction: (stores, _mode, _durability, body) => this.#lease.read(stores, body),
    };
    await ByteStore.audit(db, "data", signal, turn);
    await ByteStore.audit(db, "log", signal, turn);
  }

  async dataLength(): Promise<number> {
    this.#live();
    return this.#currentDataLength();
  }

  estimateRoom(): Promise<number | null> {
    return estimatedRoom();
  }

  logLength(): number {
    this.#live();
    return this.#logLength;
  }

  async readLog(offset: number, length: number): Promise<Uint8Array> {
    this.#live();
    if (offset < 0 || length < 0 || offset + length > this.#logLength)
      throw new StoreCorruptionError("Read outside the log");
    const target = new Uint8Array(length);
    if (length === 0) return target;
    await this.#read([this.#log.name, this.#log.indexName], (tx) => {
      this.#log.read(tx, offset, target, () => undefined);
    });
    return target;
  }

  async readLogHeaders(): Promise<readonly [Uint8Array | null, Uint8Array | null]> {
    // Guarantee 8: an earlier session of this lease may have ended before its own flush.
    if (this.#lease.logUnsettled && this.#durability === "strict") await this.flushLog();
    let headers: [Uint8Array | null, Uint8Array | null] = [null, null];
    await this.#read(["meta"], (tx) => {
      const meta = tx.store("meta");
      meta.get("header-0", (first) => {
        meta.get("header-1", (second) => {
          headers = [slotBytes(first), slotBytes(second)];
        });
      });
    });
    return headers;
  }

  /** Queues the bytes; a small append that continues the tail record joins it ("Log records"). */
  async appendLog(bytes: Uint8Array): Promise<number> {
    this.#mutable();
    const offset = this.#logLength;
    if (bytes.length === 0) return offset;
    this.#logLength += bytes.length;
    const tail = this.#logTail;
    if (
      tail !== null &&
      tail.offset + tail.length === offset &&
      tail.length + bytes.length <= tail.buffer.length
    ) {
      this.#lease.guard();
      tail.buffer.set(bytes, tail.length);
      tail.length += bytes.length;
      if (tail.queued === this.#batch) {
        this.#queuedBytes += bytes.length;
        return offset;
      }
      tail.queued = this.#batch;
      await this.#queueTail(tail, bytes.length);
      return offset;
    }
    this.#setTail(null);
    const release = this.#reserveLog(
      bytes.length < LOG_COALESCE_BYTES ? LOG_COALESCE_BYTES : bytes.length,
    );
    if (bytes.length >= LOG_COALESCE_BYTES || release === null) {
      // At the queue limit or on refused copy admission, borrow instead of allocating.
      // appendLog then waits for the transaction: the caller keeps its charge and buffer.
      let copy: Uint8Array;
      try {
        copy = release === null ? bytes : copyOf(bytes);
      } catch (error) {
        release?.();
        throw error;
      }
      await this.#enqueue(
        [this.#log],
        [],
        bytes.length,
        { kind: "write", space: this.#log, offset, bytes: copy },
        release ?? undefined,
      );
      if (release === null) await this.#commit();
      return offset;
    }
    let buffer: Uint8Array;
    try {
      buffer = new Uint8Array(LOG_COALESCE_BYTES);
    } catch (error) {
      release();
      throw error;
    }
    const started: LogTail = {
      offset,
      buffer,
      length: bytes.length,
      queued: this.#batch,
      references: 1,
      release,
    };
    started.buffer.set(bytes);
    this.#setTail(started);
    await this.#queueTail(started, bytes.length);
    return offset;
  }

  /** Writes the tail record whole, as long as it is when the transaction runs. */
  #rewrite(tail: LogTail): QueuedWrite {
    return (tx, next) => {
      this.#log.write(tx, tail.offset, tail.buffer.subarray(0, tail.length), next);
    };
  }

  async writeLogHeader(slot: 0 | 1, bytes: Uint8Array): Promise<void> {
    this.#mutable();
    if (bytes.length > LOG_HEADER_SLOT_BYTES) throw new RangeError("Log header slot overflow");
    const padded = new Uint8Array(LOG_HEADER_SLOT_BYTES);
    padded.set(bytes);
    await this.#enqueue([], ["meta"], LOG_HEADER_SLOT_BYTES, (tx, next) => {
      tx.store("meta").put(`header-${String(slot)}`, padded.buffer);
      next();
    });
  }

  /** Guarantee 3: every queued write, then a flush marker, in one barrier transaction. */
  async flushLog(): Promise<void> {
    this.#mutable();
    this.#lease.guard();
    const length = this.#logLength;
    await this.#commit({
      durability: this.#durability,
      spaces: [],
      extra: [],
      write: (tx, next) => {
        tx.store("meta").put("flush", length);
        next();
      },
    });
  }

  async truncateLog(length: number): Promise<void> {
    this.#live();
    if (this.#failure !== this.#refused) this.#mutable();
    if (length < 0 || length > this.#logLength) throw new RangeError("Truncate outside the log");
    this.#lease.guard();
    await this.#moveLogEnd(length, {
      durability: this.#durability,
      spaces: [this.#log],
      extra: [],
      revives: true,
      write: (tx, next) => {
        this.#log.clear(tx, length, Infinity, next);
      },
    });
  }

  /**
   * Commits a barrier that ends the log at `length`. The logical end moves now, in call order with
   * appends. If the barrier fails, nothing of it applied, so the end goes back to where it was: the
   * session has failed, and after refused space `truncateLog` must still accept the stored end.
   */
  async #moveLogEnd(length: number, barrier: Barrier): Promise<void> {
    const before = this.#logLength;
    this.#logLength = length;
    this.#setTail(null);
    try {
      await this.#commit(barrier);
    } catch (error) {
      this.#logLength = before;
      throw error;
    }
  }

  async resetLog(): Promise<void> {
    this.#mutable();
    this.#lease.guard();
    await this.#moveLogEnd(0, {
      durability: this.#durability,
      spaces: [this.#log],
      extra: [],
      write: (tx, next) => {
        tx.store("meta").delete("header-0");
        tx.store("meta").delete("header-1");
        this.#log.reset(tx, next);
      },
    });
  }

  close(): Promise<void> {
    if (this.#closing !== null) return this.#closing;
    this.#closed = true; // no new reservations while the existing transactions drain
    this.#closing = (async () => {
      try {
        await this.#commit().catch(() => undefined);
        if (this.#metadataCache !== null) {
          const cache = this.#metadataCache;
          this.#metadataCache = null;
          await this.#lease.releaseMetadataCache(cache);
        }
      } finally {
        this.#data.close();
        this.#log.close();
        this.#setTail(null);
      }
    })();
    return this.#closing;
  }
}

const slotBytes = (value: unknown): Uint8Array | null => {
  if (value === undefined) return null;
  if (!(value instanceof ArrayBuffer))
    throw new StoreCorruptionError("Unknown root/header record representation");
  return new Uint8Array(value);
};

/**
 * Both root records, each inspected beside the other before a failure is chosen: a malformed
 * record representation in one slot never hides a newer format (`DurableFormatError`) in the
 * other, in either slot order. A malformed record counts as an absent slot for the choice and
 * is still refused afterwards.
 */
function slotRecords(
  first: unknown,
  second: unknown,
): [Uint8Array | null, Uint8Array | null, () => void] {
  const bytes: [Uint8Array | null, Uint8Array | null] = [null, null];
  const failures: Array<() => void> = [];
  for (const [index, value] of [first, second].entries())
    try {
      bytes[index] = slotBytes(value);
    } catch (error) {
      failures.push(() => {
        throw error;
      });
    }
  return [bytes[0], bytes[1], () => inspectEvery(failures)];
}

function chooseRootRecords(
  first: unknown,
  second: unknown,
  borrow = false,
): ReturnType<typeof chooseRoot> {
  const [a, b, malformed] = slotRecords(first, second);
  let chosen: ReturnType<typeof chooseRoot> | undefined;
  inspectEvery([
    () => {
      chosen = chooseRoot(a, b, borrow);
    },
    malformed,
  ]);
  if (chosen === undefined) throw new StoreCorruptionError("Root slots were not inspected");
  return chosen;
}

/** Negative numeric meta keys are owner-private fixed pages. No ByteStore or resident index.
 * Ordinary spill has a separate namespace; its sweep cannot erase these pages.
 */
class IdbMetadata implements MetadataCacheBacking {
  readonly #retainNative: (() => () => void) | null;
  /** Starts true so startup `sweep()` clears leftover scratch metadata from a prior crashed owner. */
  #idbDirty = true;

  constructor(
    readonly lease: IdbLease,
    readonly guard: () => void,
    retainNative: (() => () => void) | null = null,
  ) {
    this.#retainNative = retainNative;
  }
  #key(page: number, bytes: Uint8Array): number {
    if (this.#retainNative !== null) {
      if (!Number.isSafeInteger(page) || page < 0 || bytes.byteLength !== 4096)
        throw new RangeError("Invalid scratch metadata page");
      return page;
    }
    if (
      !Number.isSafeInteger(page) ||
      page < 0 ||
      !Number.isSafeInteger((page + 1) * METADATA_PAGE_BYTES)
    )
      throw new RangeError("Bad metadata page");
    if (bytes.byteLength !== METADATA_PAGE_BYTES && bytes.byteLength !== METADATA_SMALL_BYTES)
      throw new RangeError("Bad metadata frame");
    return -page - 1;
  }
  validate(page: number, bytes: Uint8Array, writing: boolean): void {
    this.#key(page, bytes);
    if (this.#retainNative !== null) {
      if (
        writing &&
        (!(bytes.buffer instanceof ArrayBuffer) ||
          bytes.byteOffset !== 0 ||
          bytes.byteLength !== bytes.buffer.byteLength)
      )
        throw new TypeError("Scratch metadata requires a standalone prepaid page");
      return;
    }
    if (!writing && bytes.byteLength !== METADATA_PAGE_BYTES)
      throw new RangeError("Bad metadata read frame");
    if (
      writing &&
      (!(bytes.buffer instanceof ArrayBuffer) ||
        bytes.byteOffset !== 0 ||
        bytes.byteLength !== bytes.buffer.byteLength)
    )
      throw new TypeError("Metadata writes require a standalone prepaid frame");
  }
  async read(page: number, target: Uint8Array): Promise<void> {
    await this.load(page, target);
  }
  async load(page: number, target: Uint8Array): Promise<number> {
    this.guard();
    this.validate(page, target, false);
    const key = this.#key(page, target);
    if (this.#retainNative !== null) {
      await this.lease.read(
        ["meta"],
        (tx) =>
          tx.store("meta").get(key, (value) => {
            if (!(value instanceof ArrayBuffer) || value.byteLength !== target.length)
              throw new StoreCorruptionError("Missing scratch metadata page");
            target.set(new Uint8Array(value));
          }),
        this.#retainNative(),
      );
      return target.length;
    }
    let length = 0;
    await this.lease.read(["meta"], (tx) =>
      tx.store("meta").get(key, (value) => {
        if (
          !(value instanceof ArrayBuffer) ||
          (value.byteLength !== METADATA_PAGE_BYTES && value.byteLength !== METADATA_SMALL_BYTES)
        )
          throw new StoreCorruptionError("Missing or malformed metadata page");
        length = value.byteLength;
        target.fill(0);
        target.set(new Uint8Array(value));
      }),
    );
    return length;
  }
  async write(page: number, bytes: Uint8Array): Promise<void> {
    this.guard();
    this.validate(page, bytes, true);
    const key = this.#key(page, bytes);
    if (this.#retainNative !== null) this.#idbDirty = true;
    await this.lease.write(
      ["meta"],
      "relaxed",
      (tx) => tx.store("meta").put(key, bytes.buffer),
      this.#retainNative?.(),
    );
  }
  async writeRetained(page: number, bytes: Uint8Array, nativeSettled: () => void): Promise<void> {
    let queued = false;
    let settledCalled = false;
    let done: (() => void) | undefined;
    const finish = () => {
      if (settledCalled) return;
      settledCalled = true;
      try {
        done?.();
      } finally {
        nativeSettled();
      }
    };
    try {
      this.guard();
      this.validate(page, bytes, true);
      if (this.#retainNative !== null) this.#idbDirty = true;
      const key = this.#key(page, bytes);
      done = this.#retainNative?.();
      const write = this.lease.write(
        ["meta"],
        "relaxed",
        (tx) => tx.store("meta").put(key, bytes.buffer),
        finish,
      );
      queued = true;
      await write;
    } finally {
      if (!queued) finish();
    }
  }
  async reset(): Promise<void> {
    this.guard();
    if (this.#retainNative !== null) {
      if (!this.#idbDirty) return;
      await this.lease.write(
        ["meta"],
        "relaxed",
        (tx) => tx.store("meta").deleteRange({ lower: 0, upper: Number.MAX_SAFE_INTEGER }),
        this.#retainNative(),
      );
      this.#idbDirty = false;
      return;
    }
    await this.lease.write(["meta"], "relaxed", (tx) =>
      tx.store("meta").deleteRange({ upper: -1 }),
    );
  }
}

/** The spill store under the epoch fence: a byte space in `spill`, relaxed, never recovered. */
class IdbScratch implements ScratchSpace {
  readonly #lease: IdbLease;
  #space: Promise<ByteStore> | null = null;
  #used = false;
  /** Mutations run one after another, preserving native index and boundary state in call order. */
  #chain: Promise<void> = Promise.resolve();
  /** Optional backend registration. Lazy scratch keeps no resident record directory. */
  #memory: CacheMemory | null = null;
  #cache: IdbScratchCache | null = null;
  #metadataCache: IdbMetadataCache | null = null;

  #nativePending = 0;
  #nativeWait: Promise<void> | null = null;
  #nativeDone: (() => void) | null = null;
  #retainNative(): () => void {
    this.#nativePending++;
    let held = true;
    return () => {
      if (!held) return;
      held = false;
      if (--this.#nativePending === 0) {
        const done = this.#nativeDone;
        this.#nativeWait = null;
        this.#nativeDone = null;
        done?.();
      }
    };
  }
  #settledNative(): Promise<void> {
    if (this.#nativePending === 0) return Promise.resolve();
    return (this.#nativeWait ??= new Promise((resolve) => {
      this.#nativeDone = resolve;
    }));
  }

  constructor(lease: IdbLease) {
    this.#lease = lease;
    const register = lease.registerCache;
    if (register !== null) {
      this.#cache = new IdbScratchCache(
        {
          writeBatch: (items, nativeSettled) => this.#writeBatchDirect(items, nativeSettled),
          readInto: (offset, target) => this.#readIntoDirect(offset, target),
          idbEnd: async () => (await this.#spill()).end,
          release: (ranges) => this.#releaseDirect(ranges),
          truncate: (size) => this.#truncateDirect(size),
          disposeBacking: () => this.#disposeDirect(),
        },
        register,
        () => this.#lease.guard(),
        this.#lease.signal,
      );
    }
  }

  metadata(): ScratchMetadata {
    const register = this.#lease.registerCache;
    if (register !== null) {
      this.#metadataCache ??= new IdbMetadataCache(
        new IdbMetadata(
          this.#lease,
          () => this.#lease.guard(),
          () => this.#retainNative(),
        ),
        register,
        () => this.#lease.guard(),
        this.#lease.signal,
      );
      const cache = this.#metadataCache;
      return {
        read: (page, target) => cache.read(page, target),
        write: (page, bytes) => cache.write(page, bytes),
        reset: () => cache.reset(),
      };
    }
    const check = (page: number, bytes: Uint8Array) => {
      if (!Number.isSafeInteger(page) || page < 0 || bytes.byteLength !== 4096)
        throw new RangeError("Invalid scratch metadata page");
    };
    return {
      read: async (page, target) => {
        check(page, target);
        await this.#lease.read(
          ["meta"],
          (tx) =>
            tx.store("meta").get(page, (value) => {
              if (!(value instanceof ArrayBuffer) || value.byteLength !== target.length)
                throw new StoreCorruptionError("Missing scratch metadata page");
              target.set(new Uint8Array(value));
            }),
          this.#retainNative(),
        );
      },
      write: async (page, bytes) => {
        check(page, bytes);
        if (bytes.byteOffset !== 0 || bytes.byteLength !== bytes.buffer.byteLength)
          throw new TypeError("Scratch metadata requires a standalone prepaid page");
        await this.#lease.write(
          ["meta"],
          "relaxed",
          (tx) => tx.store("meta").put(page, bytes.buffer),
          this.#retainNative(),
        );
      },
      reset: async () => {
        await this.#lease.write(
          ["meta"],
          "relaxed",
          (tx) => tx.store("meta").deleteRange({ lower: 0, upper: Number.MAX_SAFE_INTEGER }),
          this.#retainNative(),
        );
      },
    };
  }

  #spill(): Promise<ByteStore> {
    this.#space ??= ByteStore.openLazy(this.#lease.database, "spill", this.#memory);
    return this.#space;
  }

  /** Installs backend accounting before first use; the native scratch index stays on disk. */
  chargeTo(memory: CacheMemory): void {
    if (this.#space !== null || this.#used)
      throw new TypeError("chargeTo after the spill space was opened");
    this.#memory = memory;
  }

  /** Dedicated write/read batching floor so IndexedDB spills batch even when operators fill ordinary memory. */
  ioBufferBytes(capBytes: number): number {
    return this.#cache === null ? 0 : idbScratchIoFloorBytesFor(capBytes);
  }

  /** Installs the dedicated permanent I/O batching grant into the writeback cache. */
  attachIoBudget(budget: ByteBudget, bytes: number): void {
    this.#cache?.attachIoBudget(budget, bytes);
  }

  /**
   * Drops lazy boundary state once every mutation has settled; the next
   * use discovers the boundaries again without materializing the record directory. The spill service calls this at sweep and close.
   */
  async dispose(): Promise<void> {
    if (this.#cache !== null) {
      await this.#cache.dispose();
      return;
    }
    await this.#disposeDirect();
  }

  async #disposeDirect(): Promise<void> {
    const disposing = this.#chain.then(async () => {
      await this.#settledNative();
      const space = this.#space;
      this.#space = null;
      if (space !== null) (await space.catch(() => null))?.close();
    });
    this.#chain = disposing.catch(() => undefined);
    await disposing;
  }

  #mutate(
    body: (spill: ByteStore, tx: IdbTransactionLike) => void,
    extraSettled?: () => void,
  ): Promise<void> {
    let queued = false;
    const run = this.#chain.then(async () => {
      const spill = await this.#spill();
      const done = this.#retainNative();
      const settled =
        extraSettled === undefined
          ? done
          : () => {
              try {
                done();
              } finally {
                extraSettled();
              }
            };
      queued = true;
      await transact(
        this.#lease,
        [spill],
        "relaxed",
        (tx) => {
          body(spill, tx);
        },
        [],
        settled,
      );
    });
    this.#chain = run.catch(() => undefined);
    return extraSettled === undefined
      ? run
      : run.finally(() => {
          if (!queued) extraSettled();
        });
  }

  async #writeBatchDirect(
    items: ReadonlyArray<{ readonly offset: number; readonly bytes: Uint8Array }>,
    nativeSettled: () => void,
  ): Promise<void> {
    if (items.length === 0) {
      nativeSettled();
      return;
    }
    await this.#mutate((spill, tx) => {
      inOrder(
        items.length,
        (at, next) => {
          const item = items[at];
          if (item === undefined) next();
          else spill.write(tx, item.offset, item.bytes, next);
        },
        () => undefined,
      );
    }, nativeSettled);
  }

  async write(offset: number, bytes: Uint8Array): Promise<void> {
    this.#used = true;
    if (this.#cache !== null) {
      await this.#cache.write(offset, bytes);
      return;
    }
    if (offset % 4096 !== 0 || offset < 0) throw new RangeError("Unaligned scratch extent");
    const copy = copyOf(bytes);
    await this.#mutate((spill, tx) => {
      spill.write(tx, offset, copy, () => undefined);
    });
  }

  async readInto(offset: number, target: Uint8Array): Promise<void> {
    this.#used = true;
    if (this.#cache !== null) {
      await this.#cache.readInto(offset, target);
      return;
    }
    await this.#readIntoDirect(offset, target);
  }

  async #readIntoDirect(offset: number, target: Uint8Array): Promise<void> {
    this.#lease.guard();
    const spill = await this.#spill();
    if (offset < 0 || offset + target.length > spill.end)
      throw new StoreCorruptionError("Read outside the scratch space");
    await this.#lease.read(
      [spill.name, spill.indexName],
      (tx) => {
        spill.read(tx, offset, target, () => undefined);
      },
      this.#retainNative(),
    );
  }

  /** Chunked like `releaseData` (`RELEASE_CHUNK`, a task between transactions). */
  async release(ranges: readonly DataRange[]): Promise<void> {
    this.#used = true;
    if (this.#cache !== null) {
      await this.#cache.release(ranges);
      return;
    }
    await this.#releaseDirect(ranges);
  }

  async #releaseDirect(ranges: readonly DataRange[]): Promise<void> {
    const runs = chunksOf(ranges.map(({ offset, length }) => ({ offset, length }))).map(
      (chunk, index) => {
        if (index > 0) this.#chain = this.#chain.then(yieldTask);
        return this.#mutate((spill, tx) => {
          inOrder(
            chunk.length,
            (at, next) => {
              const range = chunk[at];
              if (range === undefined) next();
              else spill.clear(tx, range.offset, range.offset + range.length, next);
            },
            () => undefined,
          );
        });
      },
    );
    await Promise.all(runs);
  }

  async truncate(size: number): Promise<void> {
    this.#used = true;
    if (this.#cache !== null) {
      await this.#cache.truncate(size);
      return;
    }
    await this.#truncateDirect(size);
  }

  async #truncateDirect(size: number): Promise<void> {
    await this.#mutate((spill, tx) => {
      spill.clear(tx, size, Infinity, () => undefined);
    });
  }
}

/** Collects outer header/fence failures so `DurableFormatError` always beats corruption. */
class HeaderChecks {
  #failed = false;
  #failure: unknown = null;
  run(check: () => void): void {
    try {
      check();
    } catch (error) {
      if (error instanceof DurableFormatError) {
        this.#failed = true;
        this.#failure = error;
        return;
      }
      if (!this.#failed) {
        this.#failed = true;
        this.#failure = error;
      }
    }
  }
  finish(): void {
    if (this.#failed) throw this.#failure;
  }
}

/**
 * All eagerly read outer gates are checked in the same native transaction as a fence CAS. Each
 * two-record family (root slots, log headers) is judged only once both records are read, so a
 * newer format in either record outranks damage (or a malformed record) in the other. Records
 * the current root's minimum-writer selector in `observed` (null when there is no root).
 */
function validateNativeHeaders(
  tx: IdbTransactionLike,
  checks: HeaderChecks,
  checked: () => void = () => undefined,
  observed: { rootWriter: number | null } = { rootWriter: null },
): void {
  const roots: [unknown, unknown] = [undefined, undefined];
  const headers: [unknown, unknown] = [undefined, undefined];
  let rootsRead = 0;
  let headersRead = 0;
  for (const slot of [0, 1] as const) {
    tx.store("roots").get(`slot-${String(slot)}`, (value) => {
      roots[slot] = value;
      if (++rootsRead === 2) {
        const [a, b, malformed] = slotRecords(roots[0], roots[1]);
        checks.run(() => {
          observed.rootWriter = currentRootWriterVersion(a, b, true);
        });
        checks.run(malformed);
      }
      checked();
    });
    tx.store("meta").get(`header-${String(slot)}`, (value) => {
      headers[slot] = value;
      if (++headersRead === 2) {
        const [a, b, malformed] = slotRecords(headers[0], headers[1]);
        checks.run(() => {
          checkLogHeaderSlots([a, b]);
        });
        checks.run(malformed);
      }
      checked();
    });
  }
}
async function replaceIdentity(
  db: TrackedConnection,
  expected: OwnerIdentity,
  next: OwnerIdentity,
): Promise<{ readonly root: number; readonly barrier: number }> {
  const observed: { rootWriter: number | null } = { rootWriter: null };
  await db.transaction(["meta", "roots"], "readwrite", "strict", (tx) => {
    const checks = new HeaderChecks();
    let checked = 0;
    const ready = () => {
      if (++checked === 5) {
        checks.finish();
        tx.store("meta").put("epoch", encodeOwnerIdentity(next).buffer);
      }
    };
    validateNativeHeaders(tx, checks, ready, observed);
    tx.store("meta").get("epoch", (value) => {
      checks.run(() => {
        requireIdentity(storedIdentity(value), expected);
      });
      ready();
    });
  });
  // The barrier is the identity this acquisition stamped; a store without a root is at it.
  return { root: observed.rootWriter ?? next.writer, barrier: next.writer };
}

/** The IndexedDB `StorageBackend` (epoch fence, spill store). */
export function createIndexedDbBackend(options: IndexedDbBackendOptions): StorageBackend {
  const rawDurability: unknown = options.durability;
  if (rawDurability !== undefined && rawDurability !== "strict" && rawDurability !== "relaxed")
    throw new TypeError("IndexedDB durability must be strict or relaxed");
  const durability: "strict" | "relaxed" = rawDurability ?? "strict";
  const locks = requirePersistentLocks(options.locks ?? contextLocks(), "indexeddb");
  const leases = new WeakSet<IdbLease>();
  const serialize = options.serializeTransactions ?? true;
  const drainMs = options.releaseDrainMs ?? IDB_CLOSE_DRAIN_MS;
  const settleMs = options.releaseSettleMs ?? IDB_ABORT_SETTLE_MS;
  const own = (lease: OwnerLease): IdbLease => {
    if (!(lease instanceof IdbLease) || !leases.has(lease))
      throw new TypeError("The lease was not acquired from this backend");
    return lease;
  };
  async function openSession(
    lease: OwnerLease,
    accounting?: StorageSessionAccounting,
  ): Promise<StoreSession> {
    const owned = own(lease);
    owned.guard();
    // only each byte space's last-record boundary. Persisted range lookup serves
    // reads/writes; full physical index checks run in audit and test-build open.
    const memory = options.memory ?? accounting?.memory ?? null;
    const registerCache = options.registerCache ?? accounting?.registerCache ?? null;
    if (registerCache !== null && owned.registerCache === null) owned.registerCache = registerCache;
    const data = await ByteStore.openLazy(owned.database, "data", memory);
    const log = await ByteStore.openLazy(owned.database, "log", memory).catch((error: unknown) => {
      data.close();
      throw error;
    });
    const session = new IdbSession(
      owned,
      data,
      log,
      options.batching ?? true,
      durability,
      memory,
      registerCache,
      owned.publication(),
    );
    // Every ordinary open runs the automatic upgrade (a no-op without I/O on a current store).
    try {
      await upgradeNativeStoreOnOpen({
        state: owned.formatState,
        session,
        guard: () => {
          owned.guard();
        },
        signal: owned.signal,
      });
    } catch (error) {
      await session.close().catch(() => undefined);
      throw error;
    }
    return session;
  }
  const backend: StorageBackend = {
    fence: "epoch",
    async acquire(acquire: AcquireOptions = {}): Promise<OwnerLease> {
      let connection: TrackedConnection | undefined,
        accepted = false,
        abandoned = false;
      const inspect = async (): Promise<OwnerIdentity> => {
        if (connection === undefined) {
          const opened = new TrackedConnection(
            await options.database(),
            serialize,
            options.observe ?? null,
            settleMs,
          );
          if (abandoned) {
            opened.close();
            throw new StoreClosedError();
          }
          connection = opened;
        }
        let identity: OwnerIdentity | undefined;
        const checks = new HeaderChecks();
        await connection.transaction(IDB_STORES, "readonly", "relaxed", (tx) => {
          validateNativeHeaders(tx, checks);
          tx.store("meta").get("epoch", (value) => {
            checks.run(() => {
              identity = storedIdentity(value);
            });
            if (value === undefined)
              for (const name of IDB_STORES)
                tx.store(name).last({}, (last) => {
                  if (last !== undefined)
                    checks.run(() => {
                      throw new StoreCorruptionError("A used store has no native fence");
                    });
                });
          });
        });
        checks.finish();
        if (identity === undefined)
          throw new StoreCorruptionError("Native fence read did not complete");
        return identity;
      };
      try {
        let formatState: { readonly root: number; readonly barrier: number } | undefined;
        const { authority, opened } = await acquireNative(
          locks,
          options.name,
          inspect,
          async (expected, next) => {
            const db = connection;
            if (db === undefined) throw new StoreClosedError();
            formatState = await replaceIdentity(db, expected, next);
            return db;
          },
          (db) => db.close(),
          acquire,
        );
        if (formatState === undefined) throw new StoreClosedError();
        const lease = new IdbLease(
          authority,
          opened,
          authority.identity.epoch,
          () => opened.drainAndClose(drainMs, settleMs),
          formatState,
        );
        lease.registerCache = options.registerCache ?? null;
        leases.add(lease);
        accepted = true;
        return lease;
      } catch (error) {
        throw forRequest(error, "none");
      } finally {
        abandoned = true;
        if (!accepted && connection !== undefined)
          await connection.drainAndClose(0, settleMs).catch(() => undefined);
      }
    },
    async open(lease: OwnerLease): Promise<StoreSession> {
      return openSession(lease);
    },
    scratch(lease: OwnerLease): ScratchSpace {
      return new IdbScratch(own(lease));
    },
  };
  registerAccountingOpener(backend, (lease, accounting) => openSession(lease, accounting));
  return backend;
}

/** The 1.0 IndexedDB database name prefix; 0.x stores are unprefixed and never touched here. */
export const INDEXEDDB_PREFIX = "minnow-core:";

/** Default bound to wait if IndexedDB reports `onblocked` during deletion. */
export const DEFAULT_IDB_DELETE_BLOCKED_MS = 5_000;

export { DEFAULT_DELETE_IN_USE_TIMEOUT_MS, type DeleteLockManagerLike };

export interface DeleteIndexedDbDatabaseOptions {
  /** IndexedDB factory; defaults to `globalThis.indexedDB`. */
  readonly indexedDB?: IDBFactory;
  /** Web Locks manager used to serialize deletions and refuse while an owner lock is held. */
  readonly locks?: DeleteLockManagerLike;
  /** How long to wait for a closing owner before refusing (default: 1 second). */
  readonly inUseTimeoutMs?: number;
  /** Optional abort signal checked before platform access and while deletion is pending. */
  readonly signal?: AbortSignal;
  /** How long to wait after `onblocked` before failing (default: 5 seconds). */
  readonly blockedTimeoutMs?: number;
}

/** Internal unlocked IndexedDB deletion for an exact raw IndexedDB database name. */
export async function deleteRawIndexedDbUnlocked(
  databaseName: string,
  factory: IDBFactory,
  blockedTimeoutMs: number,
  signal?: AbortSignal,
): Promise<void> {
  signal?.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    let settled = false;
    let blockedTimer: ReturnType<typeof setTimeout> | undefined;
    let unwatch: (() => void) | undefined;
    const watch = new SilenceWatch((silentMs) => {
      finish(() => {
        reject(new StorageUnresponsiveError(silentMs));
      });
    });
    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      if (blockedTimer !== undefined) clearTimeout(blockedTimer);
      unwatch?.();
      watch.stop();
      fn();
    };
    if (signal !== undefined) {
      unwatch = followAbort(signal, () => {
        finish(() => {
          // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- AbortSignal.reason may be any caller value.
          reject(signal.reason);
        });
      });
    }
    watch.start();
    const request = factory.deleteDatabase(databaseName);
    request.onsuccess = () => {
      finish(resolve);
    };
    request.onerror = () => {
      finish(() => {
        reject(request.error ?? new Error(`Cannot delete IndexedDB "${databaseName}"`));
      });
    };
    request.onblocked = () => {
      if (settled || blockedTimer !== undefined) return;
      watch.stop(); // Alive: from here `blockedTimeoutMs` bounds the wait.
      const failBlocked = () => {
        finish(() => {
          reject(
            new Error(
              `IndexedDB "${databaseName}" delete is blocked by an open connection (outcome unknown: the browser delete request cannot be cancelled and will complete once connections close)`,
            ),
          );
        });
      };
      if (blockedTimeoutMs === 0) failBlocked();
      else blockedTimer = setTimeout(failBlocked, blockedTimeoutMs);
    };
  });
}

/** The least time a deletion's read-only layout probe gets, however small `blockedTimeoutMs` is. */
const DELETE_PROBE_MIN_MS = 1_000;

/**
 * Internal unlocked IndexedDB deletion used by `deleteIndexedDbDatabase` and
 * `select.ts:deleteDatabase`. The `minnow-core:` prefix alone does not prove 1.0 ownership: Minnow
 * 0.x accepted any database name, including one that starts with `minnow-core:`, and another
 * application may use such a name too. So the database's object stores are inspected first
 * (read-only; a missing database is left missing) and only the native 1.0 layout, or an empty
 * database, is deleted. A 0.x layout refuses with `LegacyDataError` and any other layout with
 * `StoreCorruptionError`, both before `deleteDatabase` is called.
 */
export async function deleteIndexedDbUnlocked(
  name: string,
  factory: IDBFactory,
  blockedTimeoutMs: number,
  signal?: AbortSignal,
): Promise<void> {
  if (!(await inspectIndexedDbDelete(name, factory, blockedTimeoutMs, signal))) return;
  signal?.throwIfAborted();
  await deleteRawIndexedDbUnlocked(`${INDEXEDDB_PREFIX}${name}`, factory, blockedTimeoutMs, signal);
}

/**
 * The read-only half of `deleteIndexedDbUnlocked`: inspects `minnow-core:<name>` and throws the
 * refusal a deletion would meet (`LegacyDataError` for a 0.x layout, `StoreCorruptionError` for
 * any other), deleting nothing. Resolves `true` when a deletable database exists, `false` when
 * there is none. (`select.ts:deleteDatabase` runs the whole `deleteIndexedDbUnlocked` before it
 * touches OPFS, so this refusal never follows an OPFS removal.)
 */
async function inspectIndexedDbDelete(
  name: string,
  factory: IDBFactory,
  blockedTimeoutMs: number,
  signal?: AbortSignal,
): Promise<boolean> {
  const databaseName = `${INDEXEDDB_PREFIX}${name}`;
  signal?.throwIfAborted();
  const stores = await indexedDbStores(
    factory,
    databaseName,
    Math.max(blockedTimeoutMs, DELETE_PROBE_MIN_MS),
  );
  if (stores === null) return false;
  const refusal = indexedDbLayoutRefusal(databaseName, idbLayout(stores), "delete");
  if (refusal !== null) throw refusal;
  return true;
}

/**
 * Deletes a 1.0 IndexedDB database (`minnow-core:<name>`). Validates the name before touching the
 * platform, coordinates via Web Locks to refuse *before* calling `indexedDB.deleteDatabase` while
 * an owner or client liveness lock is held, succeeds idempotently when absent, and never touches
 * unprefixed 0.x databases. A `minnow-core:<name>` database that does not hold the 1.0 layout (a
 * 0.x database whose own name starts with `minnow-core:`, or another application's) is refused,
 * not deleted: `LegacyDataError` or `StoreCorruptionError`.
 *
 * Limit: owner-elected databases acquire `minnow:<name>:host` before opening IndexedDB, so
 * deletion always sees them; callers using low-level `createIndexedDbBackend().acquire()` directly
 * (outside `OwnerHost`) open the IDB connection during `inspect()` before acquiring the fence
 * lock, and must ensure no concurrent raw `acquire()` is in flight while deleting.
 */
export async function deleteIndexedDbDatabase(
  name: string,
  options: DeleteIndexedDbDatabaseOptions = {},
): Promise<void> {
  validateStoreName(name);
  const { signal, blockedTimeoutMs = DEFAULT_IDB_DELETE_BLOCKED_MS } = options;
  if (!Number.isSafeInteger(blockedTimeoutMs) || blockedTimeoutMs < 0)
    throw new RangeError("blockedTimeoutMs must be a non-negative safe integer");
  signal?.throwIfAborted();
  await withExclusiveDeleteLock(
    name,
    {
      ...(options.locks === undefined ? {} : { locks: options.locks }),
      ...(options.inUseTimeoutMs === undefined ? {} : { inUseTimeoutMs: options.inUseTimeoutMs }),
      ...(signal === undefined ? {} : { signal }),
    },
    async () => {
      const factory =
        options.indexedDB ?? (globalThis as { readonly indexedDB?: IDBFactory }).indexedDB;
      if (factory === undefined) return;
      await deleteIndexedDbUnlocked(name, factory, blockedTimeoutMs, signal);
    },
  );
}
