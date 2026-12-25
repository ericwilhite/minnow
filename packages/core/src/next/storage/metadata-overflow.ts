/**
 * Scratch metadata pages the browser refused space for, kept in memory instead.
 *
 * Opening a store sorts what its roots reach in owner-private pages (metadata-journal.ts). They
 * hold nothing a crash needs, so a full disk must not stop the open for them: a page whose write
 * is refused stays here, charged to the owner's memory, and is read back from here. Past
 * `METADATA_OVERFLOW_BYTES`, or when the memory is refused, the store's refusal stands.
 */
import { quotaRefusal } from "../storage-errors.js";
import type { MetadataStore } from "./contract.js";
import type { CacheMemory, OpenSpaceOptions } from "./extents.js";

/** Pages for some hundred thousand stored extents. */
export const METADATA_OVERFLOW_BYTES = 8 * 1024 * 1024;
/** The map entry and the array's own header, beside a page's bytes. */
const PAGE_OVERHEAD = 256;

export class MetadataOverflow implements MetadataStore {
  readonly #pages = new Map<number, Uint8Array>();
  #memory: CacheMemory | null = null;
  #bytes = 0;

  constructor(
    readonly backing: MetadataStore,
    readonly register: OpenSpaceOptions["registerCache"],
  ) {}

  /** Memory the pages kept here take. */
  get bytes(): number {
    return this.#bytes;
  }

  async read(page: number, target: Uint8Array): Promise<void> {
    const kept = this.#pages.get(page);
    if (kept === undefined) {
      await this.backing.read(page, target);
      return;
    }
    target.fill(0);
    target.set(kept);
  }

  async write(page: number, bytes: Uint8Array): Promise<void> {
    try {
      await this.backing.write(page, bytes);
    } catch (error) {
      if (quotaRefusal(error) === null || !this.#keep(page, bytes)) throw error;
      return;
    }
    if (this.#bytes > 0) this.#drop(page);
  }

  async reset(): Promise<void> {
    this.close();
    await this.backing.reset();
  }

  /** Gives every kept page back; the store itself stays open. */
  close(): void {
    this.#pages.clear();
    this.#memory?.release(this.#bytes);
    this.#bytes = 0;
    this.#memory?.unregister?.();
    this.#memory = null;
  }

  #keep(page: number, bytes: Uint8Array): boolean {
    this.#drop(page);
    const cost = bytes.byteLength + PAGE_OVERHEAD;
    if (this.#bytes + cost > METADATA_OVERFLOW_BYTES) return false;
    this.#memory ??= this.register({
      label: "scratch pages a full disk refused",
      evictableBytes: 0,
      evict: () => 0,
    });
    if (!this.#memory.charge(cost)) return false;
    this.#bytes += cost;
    this.#pages.set(page, bytes.slice());
    return true;
  }

  #drop(page: number): void {
    const kept = this.#pages.get(page);
    if (kept === undefined) return;
    this.#pages.delete(page);
    const cost = kept.byteLength + PAGE_OVERHEAD;
    this.#bytes -= cost;
    this.#memory?.release(cost);
  }
}
