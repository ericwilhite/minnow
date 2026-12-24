import type { PhysicalType } from "../types.js";
import type { FlatVector } from "../vector/vector.js";
import type { ColumnStore } from "./column-store.js";
import type { SpilledRun } from "./spill-pages.js";
import type { SpillIo } from "./spill-pool.js";

/**
 * Empties the wide NUMERIC coefficient arrays of a store whose chunks the window lent out as
 * batch columns. They are plain arrays, which cannot be detached: call this once no borrow
 * remains, before the store drops or closes its chunks.
 */
export function emptyWideChunks(store: ColumnStore): void {
  for (let k = 0; k < store.chunkCount; k++)
    for (let c = 0; c < store.types.length; c++) {
      const data = store.chunk(c, k).data;
      if (data.layout === "decimal" && data.coefficients.repr === "wide")
        data.coefficients.values.length = 0;
    }
}

/** A window allocation whose payload stays charged until it is cleared and detached. */
export class WindowOwner<T extends object | bigint> {
  #value: T | null;
  #buffers: ArrayBuffer[] | null = null;
  #arrays: unknown[][] | null = null;

  constructor(
    value: T,
    private readonly charge: { free(bytes: number): void },
    private bytes: number,
  ) {
    this.#value = value;
    if (ArrayBuffer.isView(value)) this.own(value);
  }

  get value(): T | null {
    return this.#value;
  }

  get byteLength(): number {
    return this.#value === null ? 0 : this.bytes;
  }

  /** Adopt an additional charge for a newly allocated part of this payload. */
  addCharge(bytes: number): void {
    this.bytes += bytes;
  }

  /** List only whole allocations, never the borrowed views into them. */
  own(...views: ArrayBufferView[]): void {
    this.ownAll(views);
  }

  /** Register dynamically sized lists without expanding them into call arguments. */
  ownAll(views: readonly ArrayBufferView[]): void {
    for (const view of views) {
      if (view.byteLength === 0) continue;
      const buffer = view.buffer;
      if (
        !(buffer instanceof ArrayBuffer) ||
        view.byteOffset !== 0 ||
        view.byteLength !== buffer.byteLength
      )
        throw new RangeError("A window owner requires the whole buffer");
      (this.#buffers ??= []).push(buffer);
    }
  }

  /** List plain arrays a result batch lends out, such as wide NUMERIC coefficients; ending the
   * borrow empties them, since they cannot be detached. */
  ownArray(array: unknown[]): void {
    if (array.length > 0) (this.#arrays ??= []).push(array);
  }

  /** Replace a scalar after admitting any growth. Drop the old value before refunding shrinkage. */
  replaceScalar(this: WindowOwner<bigint>, value: bigint, bytes: number): void {
    const released = this.bytes - bytes;
    this.#value = value;
    this.bytes = bytes;
    if (released > 0) this.charge.free(released);
  }

  /** End a result batch's borrow without refunding the reusable emission charge. */
  releaseBuffers(): void {
    const buffers = this.#buffers;
    this.#buffers = null;
    if (buffers !== null) structuredClone(null, { transfer: buffers });
    const arrays = this.#arrays;
    this.#arrays = null;
    if (arrays !== null) for (const array of arrays) array.length = 0;
  }

  release(): void {
    if (this.#value === null) return;
    this.#value = null;
    this.releaseBuffers();
    if (this.bytes > 0) this.charge.free(this.bytes);
  }
}

/** The decoder's vectors borrow views of this page's whole, caller-owned buffer. */
export class WindowPage extends WindowOwner<{
  raw: Uint8Array;
  columns: readonly FlatVector[];
}> {
  private constructor(
    data: { raw: Uint8Array; columns: readonly FlatVector[] },
    io: SpillIo,
    bytes: number,
    readonly start: number,
    public rows = 0,
  ) {
    super(data, io.pool, bytes);
    this.own(data.raw);
  }

  get columns(): readonly FlatVector[] {
    const data = this.value;
    if (data === null) throw new RangeError("A released window page was accessed");
    return data.columns;
  }

  /**
   * `beside`: how much more a step beside this page may need while the page is held. When the page
   * needs a loan, it asks for that too: the page may stay for many rows, and there is one loan.
   */
  static async read(
    io: SpillIo,
    run: SpilledRun,
    index: number,
    start: number,
    types: readonly PhysicalType[],
    beside = 0,
  ): Promise<WindowPage> {
    const ref = run.pages[index];
    if (ref === undefined) throw new RangeError("No such spill page");
    if (!io.pool.allocate(ref.length)) {
      await io.needUpTo(ref.length, ref.length + beside);
      if (!io.pool.allocate(ref.length)) throw new RangeError("A spill page could not be read");
    }
    const target = new Uint8Array(ref.length);
    const data: { raw: Uint8Array; columns: readonly FlatVector[] } = { raw: target, columns: [] };
    const owner = new WindowPage(data, io, ref.length, start);
    try {
      await io.readInto(run, ref, target);
      const held = { bytes: target, charged: ref.length };
      const { rows, columns } = await io.decode(held, types);
      owner.addCharge(held.charged - ref.length);
      owner.rows = rows;
      data.columns = columns;
      // Decoded wide NUMERIC coefficients are plain arrays: releasing the page empties them.
      for (const column of columns)
        if (column.data.layout === "decimal" && column.data.coefficients.repr === "wide")
          owner.ownArray(column.data.coefficients.values);
      return owner;
    } catch (error) {
      owner.release();
      throw error;
    }
  }
}
