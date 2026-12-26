/** Root-local scratch descriptors: fixed charged leaves and a spilled radix directory.
 * Every namespace shares one file. Record count changes disk use, never resident metadata.
 * Readers supply one prepaid record buffer; no decoded descriptors are retained here.
 */
import { ownedController } from "../signals.js";
import type { SpillFile, SpillPageRef, SpillService } from "../spill/contract.js";
import { SpillCorruptionError } from "../spill/contract.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  REGISTRY_DIRECTORY_BYTES,
  REGISTRY_DIRECTORY_LEAVES,
  REGISTRY_LEAF_BYTES,
  REGISTRY_LEAF_RECORDS,
  REGISTRY_LEVELS,
  REGISTRY_NODE_BYTES,
  REGISTRY_RECORD_BYTES,
} from "../exec/row-image-layout.js";

export { REGISTRY_DIRECTORY_BYTES, REGISTRY_RECORD_BYTES };
const RECORDS = REGISTRY_LEAF_RECORDS,
  LEAF_BYTES = REGISTRY_LEAF_BYTES,
  LEAVES = REGISTRY_DIRECTORY_LEAVES,
  NODE_BYTES = REGISTRY_NODE_BYTES,
  LEVELS = REGISTRY_LEVELS,
  NODE_MAGIC = 0x52444952,
  LEAF_MAGIC = 0x524c4546;
const F64_BYTES = new Uint8Array(8);
const F64_VIEW = new DataView(F64_BYTES.buffer);
function readU16(b: Uint8Array, o: number): number {
  return (b[o] ?? 0) | ((b[o + 1] ?? 0) << 8);
}
function writeU16(b: Uint8Array, o: number, v: number): void {
  b[o] = v & 0xff;
  b[o + 1] = (v >>> 8) & 0xff;
}
function readU32(b: Uint8Array, o: number): number {
  return (
    ((b[o] ?? 0) | ((b[o + 1] ?? 0) << 8) | ((b[o + 2] ?? 0) << 16) | ((b[o + 3] ?? 0) << 24)) >>> 0
  );
}
function writeU32(b: Uint8Array, o: number, v: number): void {
  b[o] = v & 0xff;
  b[o + 1] = (v >>> 8) & 0xff;
  b[o + 2] = (v >>> 16) & 0xff;
  b[o + 3] = (v >>> 24) & 0xff;
}
function readF64(b: Uint8Array, o: number): number {
  F64_BYTES[0] = b[o] ?? 0;
  F64_BYTES[1] = b[o + 1] ?? 0;
  F64_BYTES[2] = b[o + 2] ?? 0;
  F64_BYTES[3] = b[o + 3] ?? 0;
  F64_BYTES[4] = b[o + 4] ?? 0;
  F64_BYTES[5] = b[o + 5] ?? 0;
  F64_BYTES[6] = b[o + 6] ?? 0;
  F64_BYTES[7] = b[o + 7] ?? 0;
  return F64_VIEW.getFloat64(0, true);
}
function writeF64(b: Uint8Array, o: number, v: number): void {
  F64_VIEW.setFloat64(0, v, true);
  b[o] = F64_BYTES[0] ?? 0;
  b[o + 1] = F64_BYTES[1] ?? 0;
  b[o + 2] = F64_BYTES[2] ?? 0;
  b[o + 3] = F64_BYTES[3] ?? 0;
  b[o + 4] = F64_BYTES[4] ?? 0;
  b[o + 5] = F64_BYTES[5] ?? 0;
  b[o + 6] = F64_BYTES[6] ?? 0;
  b[o + 7] = F64_BYTES[7] ?? 0;
}
interface Leaf {
  kind: number;
  owner: number;
  block: number;
  age: number;
  dirty: boolean;
  readonly bytes: Uint8Array;
}
/**
 * The directory's work since load, summed over every directory: plain counters on its spill path
 * (never on a record copy), read by tests that bound the work per written row.
 */
export const REGISTRY_DIRECTORY_WORK = {
  /** A record block whose leaf was not resident. */
  leafMisses: 0,
  /** Misses read back from the spill file: the block was written out before it was evicted. */
  leafRereads: 0,
  /** Dirty leaves written out (each appends the leaf and its root-to-leaf path). */
  flushes: 0,
  /** Directory node and leaf pages read back from the spill file. */
  pageReads: 0,
  /** Pages appended to the spill file. */
  appends: 0,
};
export class RegistryDirectory {
  readonly #stop = ownedController();
  #signal: AbortSignal | null = null;
  #path: Uint8Array | null = null;
  #leaves: Leaf[] = [];
  #root: SpillPageRef | null = null;
  #topLevel = LEVELS;
  #file: SpillFile | null = null;
  #opening: Promise<SpillFile> | null = null;
  #pending: Promise<unknown> | null = null;
  #closing: Promise<void> | null = null;
  #failure: { readonly reason: unknown } | null = null;
  #closed = false;
  #clock = 0;
  #pathKind = -1;
  #pathOwner = -1;
  #pathBlock = -1;
  #charge: ByteCharge | null = null;
  constructor(
    charge: ByteCharge,
    readonly spill: SpillService,
    readonly queryId: number,
    signal: AbortSignal,
  ) {
    signal.throwIfAborted();
    if (!Number.isSafeInteger(queryId) || queryId < 0)
      throw new RangeError("Invalid registry query ID");
    if (!charge.allocate(REGISTRY_DIRECTORY_BYTES))
      throw new RangeError("Registry directory must be admitted before construction");
    this.#charge = charge;
    try {
      this.#signal = AbortSignal.any([signal, this.#stop.signal]);
      this.#path = new Uint8Array(LEVELS * NODE_BYTES);
      for (let k = 0; k < LEAVES; k++) {
        this.#leaves.push({
          kind: -1,
          owner: -1,
          block: -1,
          age: 0,
          dirty: false,
          bytes: new Uint8Array(LEAF_BYTES),
        });
      }
    } catch (error) {
      this.#stop.abort();
      this.#path = null;
      this.#leaves = [];
      this.#signal = null;
      this.#charge = null;
      charge.free(REGISTRY_DIRECTORY_BYTES);
      throw error;
    }
  }
  #check(): void {
    this.#signal?.throwIfAborted();
    if (this.#closed) throw new TypeError("Registry directory is closed");
    if (this.#failure) throw this.#failure.reason;
  }
  #work<T>(run: () => Promise<T>): Promise<T> {
    this.#check();
    if (this.#pending) throw new TypeError("Concurrent registry directory operation");
    const work = run().catch((reason: unknown) => {
      this.#failure = { reason };
      throw reason;
    });
    const pending = work.finally(() => {
      if (this.#pending === pending) this.#pending = null;
    });
    this.#pending = pending;
    return pending;
  }
  #validate(kind: number, id: number, bytes: Uint8Array, owner: number): void {
    if (
      !Number.isInteger(kind) ||
      kind < 0 ||
      kind > 255 ||
      !Number.isSafeInteger(id) ||
      id < 0 ||
      !Number.isSafeInteger(owner) ||
      owner < 0 ||
      bytes.length !== REGISTRY_RECORD_BYTES
    )
      throw new RangeError("Invalid registry namespace, record ID or record buffer");
  }
  #findResident(kind: number, owner: number, block: number): Leaf | null {
    for (const entry of this.#leaves) {
      if (entry.kind === kind && entry.owner === owner && entry.block === block) {
        entry.age = ++this.#clock;
        return entry;
      }
    }
    return null;
  }
  get(kind: number, id: number, into: Uint8Array, owner = 0): Promise<boolean> {
    this.#validate(kind, id, into, owner);
    this.#check();
    if (this.#pending) throw new TypeError("Concurrent registry directory operation");
    const block = Math.floor(id / RECORDS);
    const resident = this.#findResident(kind, owner, block);
    if (resident !== null) {
      const row = id % RECORDS;
      if ((readU16(resident.bytes, 24) & (1 << row)) === 0) {
        into.fill(0);
        return Promise.resolve(false);
      }
      const start = 32 + row * REGISTRY_RECORD_BYTES;
      into.set(resident.bytes.subarray(start, start + REGISTRY_RECORD_BYTES));
      return Promise.resolve(true);
    }
    return this.#work(async () => {
      const leaf = await this.#leaf(kind, owner, block);
      this.#check();
      const row = id % RECORDS;
      if ((readU16(leaf.bytes, 24) & (1 << row)) === 0) {
        into.fill(0);
        return false;
      }
      const start = 32 + row * REGISTRY_RECORD_BYTES;
      into.set(leaf.bytes.subarray(start, start + REGISTRY_RECORD_BYTES));
      return true;
    });
  }
  put(kind: number, id: number, bytes: Uint8Array, owner = 0): Promise<void> {
    this.#validate(kind, id, bytes, owner);
    this.#check();
    if (this.#pending) throw new TypeError("Concurrent registry directory operation");
    const block = Math.floor(id / RECORDS);
    const resident = this.#findResident(kind, owner, block);
    if (resident !== null) {
      const row = id % RECORDS;
      resident.bytes.set(bytes, 32 + row * REGISTRY_RECORD_BYTES);
      writeU16(resident.bytes, 24, readU16(resident.bytes, 24) | (1 << row));
      resident.dirty = true;
      return Promise.resolve();
    }
    return this.#work(async () => {
      const leaf = await this.#leaf(kind, owner, block);
      this.#check();
      const row = id % RECORDS;
      leaf.bytes.set(bytes, 32 + row * REGISTRY_RECORD_BYTES);
      writeU16(leaf.bytes, 24, readU16(leaf.bytes, 24) | (1 << row));
      leaf.dirty = true;
    });
  }
  #digit(kind: number, owner: number, block: number, level: number): number {
    // Owner (14 hex digits, almost always 0) at top, then block (13 hex digits), then kind (2 hex digits)
    // at the bottom: keeps adaptive tree depth tiny (2-5 levels instead of 29) and shares upper nodes
    // across namespaces for the same block.
    return level < 14
      ? Math.floor(owner / 16 ** (13 - level)) % 16
      : level < 27
        ? Math.floor(block / 16 ** (26 - level)) % 16
        : Math.floor(kind / 16 ** (28 - level)) % 16;
  }
  #firstNonZeroLevel(kind: number, owner: number, block: number): number {
    if (owner > 0) {
      for (let level = 0; level < 14; level++) {
        if (Math.floor(owner / 16 ** (13 - level)) % 16 !== 0) return level;
      }
    }
    if (block > 0) {
      for (let level = 14; level < 27; level++) {
        if (Math.floor(block / 16 ** (26 - level)) % 16 !== 0) return level;
      }
    }
    if (kind >= 16) return 27;
    return 28;
  }
  async #promoteTo(targetTop: number, file: SpillFile): Promise<void> {
    if (targetTop >= this.#topLevel) return;
    if (this.#root === null) {
      this.#topLevel = targetTop;
      this.#pathKind = -1;
      return;
    }
    // Wrap existing root under digit 0 at each new upper level until reaching targetTop.
    let ref = this.#root;
    const path = this.#path;
    if (!path) throw new TypeError("Registry directory is closed");
    for (let level = this.#topLevel - 1; level >= targetTop; level--) {
      const base = level * NODE_BYTES;
      const node = path.subarray(base, base + NODE_BYTES);
      node.fill(0);
      this.#setRef(path, base, 0, ref);
      REGISTRY_DIRECTORY_WORK.appends++;
      ref = await file.append(node);
      this.#check();
    }
    this.#root = ref;
    this.#topLevel = targetTop;
    this.#pathKind = -1;
  }
  #ref(buf: Uint8Array, base: number, digit: number): SpillPageRef | null {
    const at = base + 8 + digit * 16;
    const length = readU32(buf, at + 8);
    const offset = readF64(buf, at),
      checksum = readU32(buf, at + 12);
    if (length === 0) {
      if (offset !== 0 || checksum !== 0)
        throw new SpillCorruptionError("Invalid empty registry reference");
      return null;
    }
    if (!Number.isSafeInteger(offset) || offset < 0)
      throw new SpillCorruptionError("Invalid registry page offset");
    return { offset, length, checksum };
  }
  #setRef(buf: Uint8Array, base: number, digit: number, ref: SpillPageRef): void {
    const at = base + 8 + digit * 16;
    writeU32(buf, base, NODE_MAGIC);
    writeF64(buf, at, ref.offset);
    writeU32(buf, at + 8, ref.length);
    writeU32(buf, at + 12, ref.checksum);
  }
  async #open(): Promise<SpillFile> {
    this.#opening ??= this.spill.create(this.queryId, {
      allocate: () => false,
      free: () => undefined,
    });
    this.#file = await this.#opening;
    this.#check();
    return this.#file;
  }
  async #walk(kind: number, owner: number, block: number): Promise<SpillPageRef | null> {
    this.#check();
    const path = this.#path;
    if (!path) throw new TypeError("Registry directory is closed");
    if (this.#root === null) return null;
    // Any key with a non-zero digit above #topLevel has never been flushed to the tree.
    if (this.#firstNonZeroLevel(kind, owner, block) < this.#topLevel) return null;
    const top = this.#topLevel;
    let reused = top;
    if (this.#pathKind >= 0)
      for (let level = top; level < LEVELS; level++) {
        reused = level + 1;
        if (
          this.#digit(kind, owner, block, level) !==
          this.#digit(this.#pathKind, this.#pathOwner, this.#pathBlock, level)
        )
          break;
      }
    let ref: SpillPageRef | null = this.#root;
    for (let level = top; level < LEVELS; level++) {
      const base = level * NODE_BYTES;
      if (level >= reused) {
        const node = path.subarray(base, base + NODE_BYTES);
        if (ref === null) node.fill(0);
        else {
          if (!this.#file || ref.length !== NODE_BYTES)
            throw new SpillCorruptionError("Invalid registry directory page");
          REGISTRY_DIRECTORY_WORK.pageReads++;
          await this.#file.readInto(ref, node);
          this.#check();
          if (readU32(path, base) !== NODE_MAGIC)
            throw new SpillCorruptionError("Invalid registry directory magic");
        }
      }
      ref = this.#ref(path, base, this.#digit(kind, owner, block, level));
    }
    this.#pathKind = kind;
    this.#pathOwner = owner;
    this.#pathBlock = block;
    return ref;
  }
  async #flush(leaf: Leaf): Promise<void> {
    if (!leaf.dirty) return;
    REGISTRY_DIRECTORY_WORK.flushes++;
    const file = await this.#open();
    const needTop = this.#firstNonZeroLevel(leaf.kind, leaf.owner, leaf.block);
    if (needTop < this.#topLevel) await this.#promoteTo(needTop, file);
    if (this.#root === null) {
      // First flush: clear active levels in path before populating from bottom up.
      const path = this.#path;
      if (!path) throw new TypeError("Registry directory is closed");
      path.fill(0, this.#topLevel * NODE_BYTES, LEVELS * NODE_BYTES);
      this.#pathKind = leaf.kind;
      this.#pathOwner = leaf.owner;
      this.#pathBlock = leaf.block;
    } else {
      await this.#walk(leaf.kind, leaf.owner, leaf.block);
    }
    REGISTRY_DIRECTORY_WORK.appends++;
    let ref = await file.append(leaf.bytes);
    this.#check();
    const path = this.#path;
    if (!path) throw new TypeError("Registry directory is closed");
    for (let level = LEVELS - 1; level >= this.#topLevel; level--) {
      const base = level * NODE_BYTES;
      this.#setRef(path, base, this.#digit(leaf.kind, leaf.owner, leaf.block, level), ref);
      REGISTRY_DIRECTORY_WORK.appends++;
      ref = await file.append(path.subarray(base, base + NODE_BYTES));
      this.#check();
    }
    this.#root = ref;
    leaf.dirty = false;
  }
  async #leaf(kind: number, owner: number, block: number): Promise<Leaf> {
    this.#check();
    let leaf = this.#findResident(kind, owner, block);
    if (leaf === null) {
      REGISTRY_DIRECTORY_WORK.leafMisses++;
      const leaves = this.#leaves;
      let victim = leaves[0];
      if (!victim) throw new TypeError("Registry directory is closed");
      for (let i = 1; i < leaves.length; i++) {
        const candidate = leaves[i];
        if (candidate && candidate.age < victim.age) victim = candidate;
      }
      leaf = victim;
      await this.#flush(leaf);
      const ref = await this.#walk(kind, owner, block);
      if (ref) {
        if (!this.#file || ref.length !== LEAF_BYTES)
          throw new SpillCorruptionError("Invalid registry leaf size");
        REGISTRY_DIRECTORY_WORK.leafRereads++;
        REGISTRY_DIRECTORY_WORK.pageReads++;
        await this.#file.readInto(ref, leaf.bytes);
        this.#check();
        if (
          readU32(leaf.bytes, 0) !== LEAF_MAGIC ||
          readU32(leaf.bytes, 4) !== kind ||
          readF64(leaf.bytes, 8) !== owner ||
          readF64(leaf.bytes, 16) !== block
        )
          throw new SpillCorruptionError("Invalid registry leaf identity");
      } else {
        leaf.bytes.fill(0);
        writeU32(leaf.bytes, 0, LEAF_MAGIC);
        writeU32(leaf.bytes, 4, kind);
        writeF64(leaf.bytes, 8, owner);
        writeF64(leaf.bytes, 16, block);
      }
      leaf.kind = kind;
      leaf.owner = owner;
      leaf.block = block;
      leaf.dirty = false;
      leaf.age = ++this.#clock;
    }
    return leaf;
  }
  close(): Promise<void> {
    return (this.#closing ??= (async () => {
      this.#closed = true;
      this.#stop.abort(new TypeError("Registry directory is closed"));
      await this.#pending?.catch(() => undefined);
      try {
        const file = this.#file ?? (await this.#opening?.catch(() => null));
        await file?.close();
      } finally {
        this.#path = null;
        this.#leaves = [];
        this.#root = null;
        this.#topLevel = LEVELS;
        this.#file = null;
        this.#opening = null;
        this.#pending = null;
        this.#signal = null;
        this.#failure = null;
        const charge = this.#charge;
        this.#charge = null;
        charge?.free(REGISTRY_DIRECTORY_BYTES);
      }
    })());
  }
}
