/** Read leases use admitted step credit, then move to the consuming operator before it runs. */
import type { ByteBudget, ReadLease, SpaceReader } from "../access/space.js";
import { ReadDeniedError } from "../access/space.js";
import { ReadStepBoundaryError } from "../memory/governor.js";
import { ioLink, linkSignals, type LinkedSignal } from "../signals.js";

const ONCE_PEEK = { once: true } as const;
function dropLease(lease: ReadLease | null): void {
  lease?.release();
}

/** One lease's allocation can change accounts without changing its immutable byte views. */
class LeaseBudget implements ByteBudget {
  allocated = 0;
  constructor(private owner: ByteBudget) {}
  allocate(bytes: number): boolean {
    if (!this.owner.allocate(bytes)) return false;
    this.allocated += bytes;
    return true;
  }
  free(bytes: number): void {
    this.owner.free(bytes);
    this.allocated -= bytes;
  }
  move(owner: ByteBudget): boolean {
    if (!owner.allocate(this.allocated)) return false;
    this.owner.free(this.allocated);
    this.owner = owner;
    return true;
  }
}

/**
 * `step` is an isolated share of the execution's atomic minimum, not a progress loan.
 * `operator` must include its complete resident page set in that same admission. Transfer
 * allocates the destination before freeing the source, so overlap remains charged. Neither
 * account waits/grows to obtain these bytes. Growth of spillable operator state stays outside
 * this protocol and must spill rather than wait on another execution's pinned minimum.
 */
export class ReadStep {
  #pending = 0;
  #requests = 0;
  #pinned = 0;
  #tail: Promise<void> | null = null;
  constructor(
    readonly step: ByteBudget,
    readonly signal: AbortSignal,
  ) {}

  get pinnedBytes(): number {
    return this.#pinned;
  }

  get closed(): Promise<void> {
    return this.#tail ?? Promise.resolve();
  }
  get busy(): boolean {
    return this.#tail !== null;
  }

  beforeDownstream(): void {
    this.signal.throwIfAborted();
    if (this.#requests !== 0 || this.#pending !== 0 || this.#pinned !== 0)
      throw new ReadStepBoundaryError();
  }

  reader(pages: SpaceReader, nonRetaining = false): SpaceReader {
    return {
      ...(pages.transactionalReads === true ? { transactionalReads: true } : {}),
      peek: (ref, options) =>
        pages.peek(
          ref,
          nonRetaining
            ? options === undefined
              ? ONCE_PEEK
              : options.once === true
                ? options
                : { ...options, once: true }
            : options,
        ),
      parsed: (ref) => pages.parsed?.(ref) ?? null,
      attach: (ref, parsed, bytes, of) => pages.attach?.(ref, parsed, bytes, of) ?? false,
      read: (refs, options): Promise<ReadLease> => {
        this.#requests++;
        // The step's and the caller's signals, linked on their owned signals for this read and
        // released when it ends (next/signals.ts): no native composite per read. A caller's
        // per-read signal (a published memory read's I/O target) is followed through the owned
        // signal it came from to avoid creating a composite per cold read.
        // The pacing task's own signal is a source too when it is another signal, so a read whose
        // task alone is cancelled also aborts.
        const sources =
          options.signal === undefined ? [this.signal] : [this.signal, options.signal];
        const task = options.task?.signal;
        if (task !== undefined && !sources.includes(task)) sources.push(task);
        const linked = linkSignals(sources);
        const signal = linked.signal;
        const previous = this.#tail;
        const work =
          previous === null
            ? this.#read(pages, refs, options, nonRetaining, linked)
            : previous.then(() => this.#read(pages, refs, options, nonRetaining, linked));
        const tail = work.then(
          () => undefined,
          () => undefined,
        );
        this.#tail = tail;
        void tail.then(() => {
          if (this.#tail === tail) this.#tail = null;
        });
        // Cancellation wakes the caller immediately, but the private lane remains occupied
        // until the underlying I/O drains. A late lease is returned before that lane is reused.
        return new Promise<ReadLease>((resolve, reject) => {
          const cancel = () =>
            reject(
              signal.reason instanceof Error
                ? signal.reason
                : new Error("Read cancelled", { cause: signal.reason }),
            );
          if (signal.aborted) cancel();
          else signal.addEventListener("abort", cancel, { once: true });
          const done = () => {
            this.#requests--;
            signal.removeEventListener("abort", cancel);
            linked.release();
          };
          void work.then(
            (lease) => {
              done();
              // Cancelled: reject here too, not only from the listener above, which an abort
              // dispatched before it was added may never reach.
              try {
                linked.check();
                resolve(lease);
              } catch {
                lease.release();
                cancel();
              }
            },
            (error: unknown) => {
              done();
              reject(error instanceof Error ? error : new Error("Read failed", { cause: error }));
            },
          );
        });
      },
    };
  }

  async #read(
    pages: SpaceReader,
    refs: Parameters<SpaceReader["read"]>[0],
    options: Parameters<SpaceReader["read"]>[1],
    nonRetaining: boolean,
    /** The read's link of the step's and the caller's signals (`read`). */
    linked: LinkedSignal,
  ): Promise<ReadLease> {
    const check = linked.check;
    check();
    if (options.ahead === true) {
      const io = ioLink(linked.signal);
      this.#pending++;
      try {
        const { task } = options;
        const lease = await pages.read(refs, {
          ...options,
          ...(task === undefined ? {} : { task: { ...task, signal: io.signal } }),
          ...(nonRetaining ? { retain: false } : {}),
          signal: io.signal,
        });
        try {
          check();
        } catch (error) {
          lease.release();
          throw error;
        }
        return lease;
      } finally {
        this.#pending--;
        io.release();
      }
    }
    const budget = new LeaseBudget({
      allocate: (bytes) => {
        if (!this.step.allocate(bytes)) return false;
        this.#pinned += bytes;
        return true;
      },
      free: (bytes) => {
        this.step.free(bytes);
        this.#pinned -= bytes;
      },
    });
    this.#pending++;
    let lease: ReadLease | null = null;
    // The I/O's own target, one per call (next/signals.ts `ioLink`), its task's signal included:
    // whatever a reader does with its abort event cannot keep the caller's waiter, another read
    // step, or the one-pass fallback from waking. The link includes the task's own signal (`read`).
    const call = async (extra: Partial<Parameters<SpaceReader["read"]>[1]>): Promise<ReadLease> => {
      const io = ioLink(linked.signal);
      try {
        return await pages.read(refs, {
          ...options,
          ...(options.task === undefined ? {} : { task: { ...options.task, signal: io.signal } }),
          budget,
          signal: io.signal,
          reuseBuffers: false,
          ...extra,
        });
      } finally {
        io.release();
      }
    };
    try {
      try {
        lease = await call(nonRetaining && options.once !== true ? { retain: false } : {});
      } catch (error) {
        // Optional one-pass gaps/pool rounding must not expand the admitted step. The
        // ordinary verified path charges exactly the references and uses its fixed slabs.
        if (!(error instanceof ReadDeniedError) || options.once !== true) throw error;
        // Cancelled meanwhile: skip the fallback read so we do not hold the lane after rejecting.
        check();
        lease = await call({ once: false, ...(nonRetaining ? { retain: false } : {}) });
      }
      check();
      // The caller owns the decoded input and its resident readers. Retained leases are
      // charged there before a downstream operator can request any memory.
      if (!budget.move(options.budget)) throw new ReadStepBoundaryError(budget.allocated);
      return lease;
    } catch (error) {
      dropLease(lease);
      throw error;
    } finally {
      this.#pending--;
    }
  }
}
