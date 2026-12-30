/**
 * A few prepaid allocator pages in front of a scratch space's metadata, written back only when a
 * page is needed for another. The allocator's state is never recovered, so a page that is
 * recycled or reset before it is written costs no I/O at all. The storage backends keep their own
 * metadata cache, but that one gives its memory up under pressure, which is when queries spill:
 * every extent then cost a database transaction or two of bookkeeping.
 *
 * Calls are serialized by the allocator. A failed write back changes nothing: the page that was to
 * leave stays, dirty, and the new page is not taken in.
 */
import type { ScratchMetadata } from "../storage/contract.js";

interface Slot {
  page: number;
  dirty: boolean;
  bytes: Uint8Array;
}

export class ScratchPages implements ScratchMetadata {
  /** Oldest use first. */
  #slots: Slot[] = [];

  constructor(
    readonly backing: ScratchMetadata,
    /** Most pages held; the caller has charged `pages * pageBytes`. */
    readonly pages: number,
    readonly pageBytes: number,
  ) {}

  #find(page: number): Slot | undefined {
    const at = this.#slots.findIndex((slot) => slot.page === page);
    if (at < 0) return undefined;
    const [slot] = this.#slots.splice(at, 1);
    if (slot !== undefined) this.#slots.push(slot);
    return slot;
  }

  /** The slot to hold `page` next: a new one, or the least recently used one once written back. */
  async #take(page: number): Promise<Slot> {
    if (this.#slots.length < this.pages) {
      const slot = { page, dirty: false, bytes: new Uint8Array(this.pageBytes) };
      this.#slots.push(slot);
      return slot;
    }
    const slot = this.#slots[0];
    if (slot === undefined) throw new RangeError("Scratch pages need at least one slot");
    if (slot.dirty) {
      await this.backing.write(slot.page, slot.bytes);
      slot.dirty = false;
    }
    this.#slots.shift();
    this.#slots.push(slot);
    slot.page = page;
    return slot;
  }

  async read(page: number, target: Uint8Array): Promise<void> {
    const held = this.#find(page);
    if (held !== undefined) {
      target.set(held.bytes);
      return;
    }
    // Not taken in: the allocator reads a page into its own frame and writes it once it changes.
    await this.backing.read(page, target);
  }

  async write(page: number, bytes: Uint8Array): Promise<void> {
    const slot = this.#find(page) ?? (await this.#take(page));
    slot.bytes.set(bytes);
    slot.dirty = true;
  }

  async reset(): Promise<void> {
    this.#slots = [];
    await this.backing.reset();
  }

  close(): void {
    this.#slots = [];
  }
}
