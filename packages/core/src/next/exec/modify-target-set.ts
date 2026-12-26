/** Statement repeat tracking: charged bitmap leaves in memory, eight at least and more while there
 * is room, over a fixed-depth spilled radix directory.
 * Keys are (table ID, native row ID), so rekeys retain identity and tables never alias.
 * No spilled directory or file is created until a leaf has to leave memory. */
import type { SpillFile, SpillPageRef, SpillService } from "../spill/contract.js";
import { SpillCorruptionError } from "../spill/contract.js";
import type { ByteCharge } from "../vector/varlen.js";
import { ExpressionMemoryError } from "./kernels/vectors.js";
import { DENY_ALL } from "../access/space.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Grant, MemoryGovernor } from "../memory/governor.js";
import type { Rel } from "../ir/ir.js";

const LEVELS = 25,
  NODE_BYTES = 264,
  LEAF_BYTES = 128,
  LEAF_ROWS = LEAF_BYTES * 8,
  CACHE_LEAVES = 8,
  /** A leaf past the first eight, with its objects and its place in the index. */
  EXTRA_LEAF_BYTES = LEAF_BYTES + 384;
export const MODIFY_TARGET_SET_BYTES = 16384;

/** Whether the statement's input can name one stored row twice, so its targets are tracked. */
export function tracksTargets(root: Extract<Rel, { op: "modify" }>): boolean {
  return (root.kind === "update" || root.kind === "delete") && root.uniqueTargets !== true;
}
const MAGIC = 0x4d544152;
interface Leaf {
  table: number;
  block: number;
  dirty: boolean;
  /** Read or written since the hand last passed it. */
  recent: boolean;
  readonly bits: Uint8Array;
}
/** Optional memory, held until it is closed. */
interface Room {
  close(): void;
}

/** The execution a set belongs to (exec/run.ts `QueryRuntime`). */
interface TargetSetOwner {
  readonly governor: MemoryGovernor;
  readonly request: { readonly queryId: number };
  /** Counts `grant` among what the execution holds while it waits. */
  keep(grant: Grant): void;
}

/** Room for a statement's set: up to a sixteenth of the cap, of what is free at that moment. */
export function targetSetRoom(runtime: TargetSetOwner) {
  const { governor } = runtime;
  return (bytes: number): Room | null => {
    if (bytes > governor.capBytes / 32) return null;
    const grant = governor.tryAdmit({
      label: `query#${String(runtime.request.queryId)}/repeat-tracker`,
      minimumBytes: bytes,
      spillable: false,
    });
    if (grant !== null) runtime.keep(grant);
    return grant;
  };
}

function newLeaf(): Leaf {
  return { table: -1, block: -1, dirty: false, recent: false, bits: new Uint8Array(LEAF_BYTES) };
}

export class ModifyTargetSet {
  #path: Uint8Array | null;
  readonly #leaves: Leaf[] = [];
  /** The leaves in use, by table and block. */
  readonly #index = new Map<number, Map<number, Leaf>>();
  /** The leaves `[0, #used)` are in use. */
  #used = 0;
  /** The next leaf to look at when one has to leave memory. */
  #hand = 0;
  readonly #rooms: Room[] = [];
  #more: ((bytes: number) => Room | null) | null;
  #root: SpillPageRef | null = null;
  #file: SpillFile | null = null;
  #opening: Promise<SpillFile> | null = null;
  #pending: Promise<boolean> | null = null;
  #closed = false;
  #closing: Promise<void> | null = null;
  constructor(
    readonly charge: ByteCharge,
    readonly spill: SpillService,
    readonly queryId: number,
    readonly signal: AbortSignal,
    /** Admits memory for more leaves, or returns null: some then go to the spill file. */
    more: ((bytes: number) => Room | null) | null = null,
  ) {
    if (!charge.allocate(MODIFY_TARGET_SET_BYTES))
      throw new ExpressionMemoryError(MODIFY_TARGET_SET_BYTES);
    this.#path = new Uint8Array(LEVELS * NODE_BYTES);
    this.#more = more;
    for (let k = 0; k < CACHE_LEAVES; k++) this.#leaves.push(newLeaf());
  }
  /** Whether the row was marked before; it is now. */
  testAndSet(table: number, row: number): MaybePromise<boolean> {
    if (this.#closed) return Promise.reject(new TypeError("Repeat tracker is closed"));
    if (this.#pending) throw new TypeError("Concurrent repeat-tracker operation");
    const leaf = this.#index.get(table)?.get(Math.floor(row / LEAF_ROWS));
    if (leaf !== undefined && !this.signal.aborted) return this.#set(leaf, row);
    const work = this.#mark(table, row);
    this.#pending = work;
    void work
      .finally(() => {
        if (this.#pending === work) this.#pending = null;
      })
      .catch(() => undefined);
    return work;
  }
  #check(): void {
    this.signal.throwIfAborted();
    if (this.#closed) throw new TypeError("Repeat tracker is closed");
  }
  #digit(table: number, block: number, level: number): number {
    return level < 14
      ? Math.floor(table / 16 ** (13 - level)) % 16
      : Math.floor(block / 16 ** (24 - level)) % 16;
  }
  #ref(node: Uint8Array, digit: number): SpillPageRef | null {
    const view = new DataView(node.buffer, node.byteOffset, node.byteLength),
      at = 8 + 16 * digit;
    const length = view.getUint32(at + 8, true);
    return length === 0
      ? null
      : { offset: view.getFloat64(at, true), length, checksum: view.getUint32(at + 12, true) };
  }
  #setRef(node: Uint8Array, digit: number, ref: SpillPageRef): void {
    const view = new DataView(node.buffer, node.byteOffset, node.byteLength),
      at = 8 + 16 * digit;
    view.setUint32(0, MAGIC, true);
    view.setFloat64(at, ref.offset, true);
    view.setUint32(at + 8, ref.length, true);
    view.setUint32(at + 12, ref.checksum, true);
  }
  async #open(): Promise<SpillFile> {
    // Directory/bitmap buffers are prepaid; disable optional service write batching.
    this.#opening ??= this.spill.create(this.queryId, DENY_ALL);
    this.#file = await this.#opening;
    this.#check();
    return this.#file;
  }
  async #walk(table: number, block: number): Promise<SpillPageRef | null> {
    this.#check();
    const path = this.#path;
    if (!path) throw new TypeError("Repeat tracker is closed");
    let ref = this.#root;
    for (let level = 0; level < LEVELS; level++) {
      const node = path.subarray(level * NODE_BYTES, (level + 1) * NODE_BYTES);
      if (ref === null) node.fill(0);
      else {
        if (ref.length !== NODE_BYTES || !this.#file)
          throw new SpillCorruptionError("Invalid repeat directory page");
        await this.#file.readInto(ref, node);
        this.#check();
        if (new DataView(node.buffer, node.byteOffset).getUint32(0, true) !== MAGIC)
          throw new SpillCorruptionError("Invalid repeat directory magic");
      }
      ref = this.#ref(node, this.#digit(table, block, level));
    }
    return ref;
  }
  async #flush(leaf: Leaf): Promise<void> {
    if (!leaf.dirty) return;
    const file = await this.#open();
    await this.#walk(leaf.table, leaf.block);
    let ref = await file.append(leaf.bits);
    this.#check();
    const path = this.#path;
    if (!path) throw new TypeError("Repeat tracker is closed");
    for (let level = LEVELS - 1; level >= 0; level--) {
      const node = path.subarray(level * NODE_BYTES, (level + 1) * NODE_BYTES);
      this.#setRef(node, this.#digit(leaf.table, leaf.block, level), ref);
      ref = await file.append(node);
      this.#check();
    }
    this.#root = ref;
    leaf.dirty = false;
  }
  async #mark(table: number, row: number): Promise<boolean> {
    this.#check();
    if (!Number.isSafeInteger(table) || table < 0 || !Number.isSafeInteger(row) || row < 0)
      throw new RangeError("Repeat identity must be a nonnegative safe integer");
    const block = Math.floor(row / LEAF_ROWS);
    const leaf = await this.#freeLeaf();
    const ref = this.#root === null ? null : await this.#walk(table, block);
    if (ref) {
      if (ref.length !== LEAF_BYTES || !this.#file)
        throw new SpillCorruptionError("Invalid repeat bitmap page");
      await this.#file.readInto(ref, leaf.bits);
      this.#check();
    } else leaf.bits.fill(0);
    leaf.table = table;
    leaf.block = block;
    leaf.dirty = false;
    let blocks = this.#index.get(table);
    if (blocks === undefined) this.#index.set(table, (blocks = new Map<number, Leaf>()));
    blocks.set(block, leaf);
    return this.#set(leaf, row);
  }
  /** A leaf that holds no block: an unused or a new one, else one whose block goes to the file. */
  async #freeLeaf(): Promise<Leaf> {
    if (this.#used === this.#leaves.length) {
      const room = this.#more?.(this.#used * EXTRA_LEAF_BYTES) ?? null;
      if (room === null) this.#more = null;
      else {
        this.#rooms.push(room);
        for (let k = this.#used; k > 0; k--) this.#leaves.push(newLeaf());
      }
    }
    const unused = this.#leaves[this.#used];
    if (unused !== undefined) {
      this.#used++;
      return unused;
    }
    for (;;) {
      const leaf = this.#leaves[this.#hand];
      if (leaf === undefined) throw new TypeError("Repeat tracker is closed");
      this.#hand = (this.#hand + 1) % this.#leaves.length;
      if (leaf.recent) {
        leaf.recent = false;
        continue;
      }
      await this.#flush(leaf);
      this.#index.get(leaf.table)?.delete(leaf.block);
      return leaf;
    }
  }
  #set(leaf: Leaf, row: number): boolean {
    leaf.recent = true;
    const bit = row % LEAF_ROWS,
      at = bit >>> 3,
      mask = 1 << (bit & 7),
      previous = leaf.bits[at] ?? 0;
    if ((previous & mask) !== 0) return true;
    leaf.bits[at] = previous | mask;
    leaf.dirty = true;
    return false;
  }
  close(): void | Promise<void> {
    if (this.#closing) return this.#closing;
    if (this.#closed) return;
    this.#closed = true;
    const release = () => {
      this.#root = null;
      this.#path = null;
      this.#leaves.length = 0;
      this.#index.clear();
      for (const room of this.#rooms.splice(0)) room.close();
      this.charge.free(MODIFY_TARGET_SET_BYTES);
    };
    if (!this.#pending && !this.#opening) {
      release();
      return;
    }
    return (this.#closing = (async () => {
      try {
        await this.#pending?.catch(() => undefined);
        const file = await this.#opening?.catch(() => null);
        await file?.close();
      } finally {
        this.#file = null;
        this.#opening = null;
        release();
      }
    })());
  }
}
