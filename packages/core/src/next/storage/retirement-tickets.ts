/** Two-generation reclaim tickets live on disk. The queue retains immutable A/B snapshots and, when
 * publication already proved it, their disk difference; never a resident retired-offset index.
 * Caller holds the workspace lock before the mutation barrier; all methods use prepaid frames and
 * perform no governor admission or caller wait.
 */
import { pauseIfDue, type TaskWork } from "../task.js";
import { DATA_ALIGN, StoreCorruptionError, type DataRange } from "./contract.js";
import { SpaceFailedError } from "../storage-errors.js";
import { openPairs, mergeExtents } from "./metadata-extents.js";
import { MetadataJournal } from "./metadata-journal.js";
import { pairPhase, type MetadataWork } from "./metadata-work.js";
import { disposeSnapshot } from "./extent-snapshot.js";

const TICKET_BYTES = 32;
export const RECLAIM_BATCH_RANGES = 256;
interface Ticket {
  readonly handle: number;
  readonly generation: number;
  readonly before: number;
  readonly after: number;
  readonly bytes: number;
  /** Exact A-B worklist already proved during publication, or zero for startup/legacy callers. */
  readonly difference: number;
  readonly next: number;
}
export class RetirementTickets {
  #head = 0;
  /** The head ticket's generation, or null when there is no head or it is not known yet. */
  #headGeneration: number | null = null;
  #tail = 0;
  #waiting = 0;
  /** The newest committed ticket: the only one whose space may still wait for a publish. */
  #newest = { generation: -1, bytes: 0 };
  #prepared: Ticket | null = null;
  /**
   * Set when a reclaim failed after handing some of the head ticket's ranges to `release`: the
   * ticket stays at the head, so reclaiming it again would free those ranges twice and count
   * their bytes out of `waitingBytes` twice. Every later `prepare` and `reclaim` refuses with
   * `SpaceFailedError` instead; a reopen rebuilds free space from the durable roots.
   */
  #partial: { readonly cause: unknown } | null = null;
  constructor(readonly journal: MetadataJournal) {}
  #usable(): void {
    if (this.#partial !== null) throw new SpaceFailedError(this.#partial.cause);
  }
  get waitingBytes(): number {
    return this.#waiting;
  }
  /**
   * The bytes of `waitingBytes` that the publish after `generation` (the current one) makes
   * eligible. Older tickets have had that publish: they wait only for an older pin.
   */
  awaitingPublish(generation: number): number {
    return this.#newest.generation >= generation ? this.#newest.bytes : 0;
  }
  /**
   * True when `reclaim(generation, oldestPin)` is known, without I/O, to release nothing: there is
   * no ticket, or the head ticket is not yet eligible (the same test `reclaim` makes before it
   * does anything; later tickets are of later generations, so none is eligible either). False
   * when reclaim may have work, or must run to report a failure.
   */
  reclaimIdle(generation: number, oldestPin: number | null): boolean {
    if (this.#partial !== null) return false;
    if (this.#head === 0) return true;
    const head = this.#headGeneration;
    return head !== null && (generation < head + 1 || (oldestPin ?? Infinity) < head);
  }
  /** All fallible ticket I/O is prepared before native root publication. Workspace serialization
   * keeps the provisional tail link invisible to a reclaimer until commit or abort. `difference`,
   * when nonzero, must be the immutable sorted claims validated against before/after by the
   * publication proof, with exactly `bytes` rounded bytes. It is retained, never copied into RAM.
   */
  async prepare(
    generation: number,
    before: number,
    after: number,
    bytes: number,
    difference = 0,
  ): Promise<void> {
    if (this.#prepared !== null) throw new TypeError("A ticket is already prepared");
    this.#usable();
    if (
      !Number.isSafeInteger(generation) ||
      generation < 0 ||
      !Number.isSafeInteger(bytes) ||
      bytes < 0 ||
      !Number.isSafeInteger(difference) ||
      difference < 0
    )
      throw new RangeError("Invalid retirement ticket");
    if (bytes === 0) {
      this.#prepared = { handle: 0, generation, before, after, bytes, difference: 0, next: 0 };
      return;
    }
    const state = { handle: 0, keptBefore: false, keptAfter: false, keptDifference: false };
    try {
      await this.journal.workspace.run("spool", async () => {
        await this.journal.retain(before);
        state.keptBefore = true;
        await this.journal.retain(after);
        state.keptAfter = true;
        if (difference !== 0) {
          await this.journal.retain(difference);
          state.keptDifference = true;
        }
        const writer = await this.journal.writer(1, generation);
        try {
          const value = new Uint8Array(TICKET_BYTES),
            view = new DataView(value.buffer);
          view.setFloat64(0, before, true);
          view.setFloat64(8, after, true);
          view.setFloat64(16, bytes, true);
          view.setFloat64(24, difference, true);
          await writer.append(value);
          state.handle = await writer.finish();
          if (this.#tail !== 0) await this.journal.link(this.#tail, state.handle);
        } catch (error) {
          await writer.abort().catch(() => undefined);
          throw error;
        }
      });
      this.#prepared = {
        handle: state.handle,
        generation,
        before,
        after,
        bytes,
        difference,
        next: 0,
      };
    } catch (error) {
      for (const owned of [
        state.handle,
        state.keptBefore ? before : 0,
        state.keptAfter ? after : 0,
        state.keptDifference ? difference : 0,
      ])
        if (owned !== 0) await disposeSnapshot(this.journal, owned).catch(() => undefined);
      throw error;
    }
  }
  /** Installation is scalar-only: no allocating, native I/O or admission after durable publish. */
  commit(): void {
    const ticket = this.#prepared;
    if (ticket === null) throw new TypeError("No prepared retirement ticket");
    this.#prepared = null;
    if (ticket.handle === 0) return;
    if (this.#head === 0) {
      this.#head = ticket.handle;
      this.#headGeneration = ticket.generation;
    }
    this.#tail = ticket.handle;
    this.#waiting += ticket.bytes;
    this.#newest = { generation: ticket.generation, bytes: ticket.bytes };
  }
  async abort(): Promise<void> {
    const ticket = this.#prepared;
    if (ticket === null) return;
    this.#prepared = null;
    if (ticket.handle === 0) return;
    await this.journal.workspace.run("spool", async () => {
      if (this.#tail !== 0) await this.journal.link(this.#tail, 0);
      await this.journal.release(ticket.handle);
      await this.journal.release(ticket.before);
      await this.journal.release(ticket.after);
      if (ticket.difference !== 0) await this.journal.release(ticket.difference);
    });
  }
  async #read(handle: number): Promise<Ticket> {
    return this.journal.workspace.run("spool", async () => {
      const descriptor = await this.journal.describe(handle);
      if (descriptor.length !== TICKET_BYTES)
        throw new StoreCorruptionError("Bad retirement ticket size");
      const cursor = await this.journal.cursor(handle, 1);
      try {
        const bytes = await cursor.next();
        if (bytes?.length !== TICKET_BYTES)
          throw new StoreCorruptionError("Short retirement ticket");
        const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
        const before = view.getFloat64(0, true),
          after = view.getFloat64(8, true),
          size = view.getFloat64(16, true),
          difference = view.getFloat64(24, true);
        if (
          ![before, after, size].every((n) => Number.isSafeInteger(n) && n > 0) ||
          !Number.isSafeInteger(difference) ||
          difference < 0
        )
          throw new StoreCorruptionError("Bad retirement ticket coordinates");
        return {
          handle,
          generation: descriptor.tag,
          next: descriptor.next,
          before,
          after,
          bytes: size,
          difference,
        };
      } finally {
        await cursor.close();
      }
    });
  }
  /** Generate the entire worklist before any native list allocation is released. A/B descriptors
   * and all their pages remain referenced until the final <=256-range release batch completes.
   */
  async reclaim(
    generation: number,
    oldestPin: number | null,
    release: (ranges: readonly DataRange[]) => Promise<void>,
    work?: TaskWork,
    io?: MetadataWork,
  ): Promise<void> {
    if (this.#prepared !== null) throw new TypeError("Reclaim during ticket preparation");
    this.#usable();
    while (this.#head !== 0) {
      const ticket = await this.#read(this.#head);
      this.#headGeneration = ticket.generation;
      if (generation < ticket.generation + 1 || (oldestPin ?? Infinity) < ticket.generation) return;
      let worklist = 0,
        failed = false;
      // Set inside the release phase's callback, so an object: read after it in `catch`.
      const progress = { released: false };
      try {
        // A supplied difference has already been checked against these exact immutable roots
        // under the publication barrier. Keep their references for reclaim/audit, but do not rescan
        // them at reclaim. Startup tickets still derive the difference here.
        if (ticket.difference !== 0) worklist = ticket.difference;
        else
          await pairPhase(this.journal, io, "merge", async (slots) => {
            worklist = await mergeExtents(
              this.journal,
              ticket.before,
              ticket.after,
              "difference",
              work,
              "exact",
              slots,
            );
          });
        await this.journal.workspace.run("release", async () => {
          const pairs = await openPairs(this.journal, worklist, 1, true);
          try {
            let more = await pairs.next(work),
              total = 0;
            while (more) {
              const ranges: DataRange[] = [];
              let bytes = 0;
              while (more && ranges.length < RECLAIM_BATCH_RANGES) {
                if (ranges.length % 128 === 0) {
                  const pending = pauseIfDue(work);
                  if (pending !== undefined) await pending;
                }
                const length = Math.ceil(pairs.length / DATA_ALIGN) * DATA_ALIGN;
                ranges.push({ offset: pairs.offset, length });
                bytes += length;
                more = await pairs.next(work);
              }
              if (total + bytes > ticket.bytes)
                throw new StoreCorruptionError("Retirement worklist exceeds ticket");
              // From here a failure leaves the head ticket part-released (`#partial`).
              progress.released = true;
              await release(ranges);
              total += bytes;
              this.#waiting -= bytes;
            }
            if (total !== ticket.bytes)
              throw new StoreCorruptionError("Retirement worklist disagrees with ticket");
          } finally {
            await pairs.close();
          }
        });
        await this.journal.workspace.run("spool", async () => {
          await this.journal.release(ticket.before);
          await this.journal.release(ticket.after);
          if (ticket.difference !== 0) await this.journal.release(ticket.difference);
          await this.journal.release(ticket.handle);
        });
        this.#head = ticket.next;
        // The next ticket's generation is read when it is reclaimed: unknown until then.
        this.#headGeneration = null;
        if (this.#head === 0) this.#tail = 0;
      } catch (error) {
        failed = true;
        if (progress.released) this.#partial = { cause: error };
        throw error;
      } finally {
        if (worklist !== 0 && worklist !== ticket.difference) {
          await discardWork(this.journal, worklist, failed);
        }
      }
    }
  }
  /**
   * Audit only, under the workspace lock: each waiting ticket, oldest first. `difference` is what
   * it retired, or 0 where that is not worked out yet.
   */
  async forEachWaiting(
    visit: (ticket: Pick<Ticket, "before" | "after" | "difference">) => Promise<void>,
    work?: TaskWork,
  ): Promise<void> {
    let head = this.#head;
    while (head !== 0) {
      const pending = pauseIfDue(work);
      if (pending !== undefined) await pending;
      const ticket = await this.#read(head);
      await visit(ticket);
      head = ticket.next;
    }
  }
}

async function discardWork(journal: MetadataJournal, handle: number, failed: boolean) {
  try {
    await disposeSnapshot(journal, handle);
  } catch (error) {
    if (!failed) throw error;
  }
}
