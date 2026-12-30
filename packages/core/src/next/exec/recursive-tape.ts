/** FIFO spill pages with a bounded binary directory; no in-memory page-ref list. */
import type { PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import type { SpillPageRef } from "../spill/contract.js";
import { SpillCorruptionError } from "../spill/contract.js";
import { int64At } from "../vector/int64.js";
import { SpillIo } from "./spill-pool.js";
import { SpilledRun, SpillClosedError, type DecodedPage } from "./spill-pages.js";
// Byte offsets are safe JS integers: fewer than 2^53 pages, hence at most 53 carry levels.
const LEVELS = 53,
  METADATA = 16384;
const INDEX_TYPES = [
  { kind: "int64" },
  { kind: "int32", bits: 32 },
  { kind: "int32", bits: 32 },
] as const satisfies readonly PhysicalType[];
interface Frame {
  readonly ref: SpillPageRef;
  readonly level: number;
}
interface ReadPage {
  readonly page: { bytes: Uint8Array; charged: number };
  readonly decoded: DecodedPage;
}
/** One pass over a tape, in append order. */
export class TapeReader {
  /** The next root, and the pages still to read below the one before it. */
  #root = LEVELS;
  readonly #stack: Frame[] = [];
  #held: ReadPage | null = null;
  constructor(
    readonly run: SpilledRun,
    readonly roots: ReadonlyArray<SpillPageRef | null>,
    readonly types: readonly PhysicalType[],
    readonly io: SpillIo,
    readonly beforeLeaf: ((bytes: number) => Promise<void>) | undefined,
    readonly check: () => void,
  ) {}
  /** The next page of rows, or null; the one before it is given back. */
  async next(): Promise<DecodedPage | null> {
    this.release();
    for (;;) {
      this.check();
      const frame = this.#stack.pop() ?? this.#nextRoot();
      if (frame === null) return null;
      if (frame.level === 0) {
        await this.beforeLeaf?.(frame.ref.length);
        this.#held = await this.#read(frame.ref, this.types);
        return this.#held.decoded;
      }
      const node = await this.#read(frame.ref, INDEX_TYPES);
      try {
        this.#open(node.decoded, frame.level - 1);
      } finally {
        this.io.releasePage(node.page);
      }
    }
  }
  /** Gives the page read last back. */
  release(): void {
    const held = this.#held;
    this.#held = null;
    if (held !== null) this.io.releasePage(held.page);
  }
  /** Carry roots high-to-low are successive chunks in original append order. */
  #nextRoot(): Frame | null {
    while (this.#root > 0) {
      const level = --this.#root,
        ref = this.roots[level];
      if (ref != null) return { ref, level };
    }
    return null;
  }
  #open({ rows, columns }: DecodedPage, level: number): void {
    const offsets = columns[0]?.data,
      lengths = columns[1]?.data,
      checksums = columns[2]?.data;
    if (
      rows !== 2 ||
      offsets?.layout !== "int64" ||
      lengths?.layout !== "i32" ||
      checksums?.layout !== "i32"
    )
      throw new SpillCorruptionError("Invalid recursive directory");
    if (this.#stack.length + 2 > LEVELS)
      throw new SpillCorruptionError("Recursive directory depth");
    for (const k of [1, 0]) {
      const offset = Number(int64At(offsets.values, k)),
        length = lengths.values[k] ?? 0;
      if (!Number.isSafeInteger(offset) || offset < 0 || length <= 0)
        throw new SpillCorruptionError("Invalid recursive directory reference");
      this.#stack.push({
        ref: { offset, length, checksum: (checksums.values[k] ?? 0) >>> 0 },
        level,
      });
    }
  }
  async #read(ref: SpillPageRef, types: readonly PhysicalType[]): Promise<ReadPage> {
    this.check();
    const paced = this.io.pace?.();
    if (paced != null) await paced;
    this.check();
    const page = await this.io.readRef(this.run, ref);
    try {
      this.check();
      const decoded = await this.io.decode(page, types);
      this.check();
      return { page, decoded };
    } catch (error) {
      this.io.releasePage(page);
      throw error;
    }
  }
}
export class RecursiveTape {
  readonly run: SpilledRun;
  readonly #roots: Array<SpillPageRef | null>;
  readonly #offset: Float64Array;
  readonly #length: Int32Array;
  readonly #checksum: Int32Array;
  readonly #index: readonly FlatVector[];
  #sequence = 0;
  #closed = false;
  #closing: Promise<void> | null = null;
  #reading = false;
  constructor(
    readonly io: SpillIo,
    readonly id: number,
  ) {
    if (!io.pool.allocate(METADATA))
      throw new RangeError("Recursive tape metadata must be admitted");
    this.run = new SpilledRun();
    this.#roots = new Array<SpillPageRef | null>(LEVELS).fill(null);
    this.#offset = new Float64Array(2);
    this.#length = new Int32Array(2);
    this.#checksum = new Int32Array(2);
    this.#index = [
      {
        form: "flat",
        type: INDEX_TYPES[0],
        length: 2,
        validity: null,
        data: { layout: "int64", values: { repr: "safe", values: this.#offset } },
      },
      {
        form: "flat",
        type: INDEX_TYPES[1],
        length: 2,
        validity: null,
        data: { layout: "i32", values: this.#length },
      },
      {
        form: "flat",
        type: INDEX_TYPES[2],
        length: 2,
        validity: null,
        data: { layout: "i32", values: this.#checksum },
      },
    ];
  }
  #check(): void {
    this.io.checkAborted();
    if (this.#closed) throw new SpillClosedError();
  }
  async #append(
    columns: readonly FlatVector[],
    rows: number,
    counted: number,
  ): Promise<SpillPageRef> {
    this.#check();
    const paced = this.io.pace?.();
    if (paced != null) await paced;
    this.#check();
    const header = {
      queryId: this.io.context.queryId,
      run: this.id,
      partition: this.id,
      sequence: this.#sequence++,
    };
    let page = this.io.pages.encode(header, columns, rows);
    if (page === null) {
      await this.io.need(this.io.pages.growthFor(columns, rows));
      this.#check();
      page = this.io.pages.encode(header, columns, rows);
      if (page === null) throw new RangeError("Recursive page must fit its prepaid pool");
    }
    await this.io.files.append(this.run, page, counted);
    const ref = this.run.pages.pop();
    if (ref === undefined) throw new Error("Missing recursive page reference");
    this.#check();
    return ref;
  }
  async append(columns: readonly FlatVector[], rows: number): Promise<void> {
    if (this.#reading) throw new TypeError("Append after recursive tape read");
    let ref = await this.#append(columns, rows, rows),
      level = 0;
    while (this.#roots[level] !== null) {
      const left = this.#roots[level];
      if (left == null) throw new RangeError("Recursive spill offset exceeds safe integers");
      for (let k = 0; k < 2; k++) {
        const child = k === 0 ? left : ref;
        this.#offset[k] = child.offset;
        this.#length[k] = child.length;
        this.#checksum[k] = child.checksum;
      }
      ref = await this.#append(this.#index, 2, 0);
      this.#roots[level] = null;
      level++;
    }
    this.#roots[level] = ref;
  }
  each(
    types: readonly PhysicalType[],
    visit: (columns: readonly Vector[], rows: number) => Promise<boolean>,
    beforeLeaf?: (bytes: number) => Promise<void>,
  ): Promise<void> {
    return this.#each(types, visit, null, beforeLeaf);
  }
  /** Copy into caller-prepaid ordinary scratch, then retire read buffers/loans BEFORE
   * continuation. Trigger AFTER queues append during continuation; no read loan may span it. */
  eachCopied(
    types: readonly PhysicalType[],
    copy: (columns: readonly Vector[], rows: number) => void,
    visit: () => Promise<boolean>,
  ): Promise<void> {
    return this.#each(types, () => visit(), copy);
  }
  async #each(
    types: readonly PhysicalType[],
    visit: (columns: readonly Vector[], rows: number) => Promise<boolean>,
    copy: ((columns: readonly Vector[], rows: number) => void) | null,
    beforeLeaf?: (bytes: number) => Promise<void>,
  ): Promise<void> {
    const reader = this.reader(types, this.io, beforeLeaf);
    try {
      for (;;) {
        let page = await reader.next();
        if (page === null) return;
        if (copy === null) {
          if (!(await visit(page.columns, page.rows))) return;
          continue;
        }
        copy(page.columns, page.rows);
        // Drop native buffers before async continuation.
        page = null;
        reader.release();
        this.#check();
        if (!(await visit([], 0))) return;
      }
    } finally {
      reader.release();
    }
  }

  /**
   * Reads the pages from the first one, through buffers of `io`. Several readers may be open at
   * once, each with its own `io`. The tape takes no more pages then.
   */
  reader(
    types: readonly PhysicalType[],
    io: SpillIo = this.io,
    beforeLeaf?: (bytes: number) => Promise<void>,
  ): TapeReader {
    this.#reading = true;
    return new TapeReader(this.run, this.#roots, types, io, beforeLeaf, () => {
      this.#check();
    });
  }
  close(): Promise<void> {
    if (this.#closing !== null) return this.#closing;
    this.#closed = true;
    this.#closing = (async () => {
      try {
        await this.io.files.release(this.run);
      } finally {
        this.#roots.fill(null);
        this.io.pool.free(METADATA);
      }
    })();
    return this.#closing;
  }
}
