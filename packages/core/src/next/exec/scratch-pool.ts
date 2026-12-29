/**
 * Small, governor-charged pool of internal operator scratch `ArrayBuffer`s.
 *
 * Buffers pooled here are strictly internal to operators (borrowed expression scratch,
 * non-transferred join/sort stores, non-transferred columnar gather batches) and are NEVER
 * reachable from a client result, cursor, live snapshot, or transferred message.
 * Every cached buffer is charged to the governor as an `EvictableCache` and evicted on demand.
 */
import {
  OBJECT_OVERHEAD_BYTES,
  type EvictableCache,
  type MemoryGovernor,
} from "../memory/governor.js";
import type { FlatVector } from "../vector/vector.js";
import { baseGovernor } from "./preparation.js";
import { outputCapacity } from "./return-pool.js";

const ENTRY_OVERHEAD = 2 * OBJECT_OVERHEAD_BYTES;
export const SCRATCH_POOL_MIN_BYTES = 4096;
export const SCRATCH_POOL_MAX_BYTES = 1 << 20;
const DEFAULT_CAP_BYTES = 4 << 20;

const poolsByGovernor = new WeakMap<MemoryGovernor, ScratchBufferPool>();

/** Quarter-power-of-two size class for pooled scratch buffers. */
export function scratchCapacity(bytes: number): number {
  return bytes <= SCRATCH_POOL_MIN_BYTES ? SCRATCH_POOL_MIN_BYTES : outputCapacity(bytes);
}

/** The engine's internal scratch buffer pool for `governor`, or null when unattached. */
export function scratchPoolFor(governor: MemoryGovernor): ScratchBufferPool | null {
  return poolsByGovernor.get(baseGovernor(governor)) ?? null;
}

export class ScratchBufferPool implements EvictableCache {
  readonly capBytes: number;
  readonly #governor: MemoryGovernor;
  readonly #memory: ReturnType<MemoryGovernor["registerCache"]>;
  readonly #idle = new Map<number, ArrayBuffer[]>();
  readonly #stored = new WeakSet<ArrayBuffer>();
  #bytes = 0;
  #closed = false;

  constructor(governor: MemoryGovernor, capBytes?: number) {
    const owner = baseGovernor(governor);
    this.#governor = owner;
    this.capBytes = Math.max(
      0,
      capBytes ?? Math.min(DEFAULT_CAP_BYTES, Math.floor(owner.capBytes / 16)),
    );
    this.#memory = owner.registerCache(this);
    poolsByGovernor.set(owner, this);
  }

  get evictableBytes(): number {
    return this.#bytes;
  }

  get oldestUnusedAt(): number | undefined {
    return this.#bytes > 0 ? 0 : undefined;
  }

  /** Takes an idle buffer of exact length `bytes`, releasing its cache charge first. */
  takeExact(bytes: number): ArrayBuffer | null {
    if (this.#closed || bytes < SCRATCH_POOL_MIN_BYTES || bytes > SCRATCH_POOL_MAX_BYTES)
      return null;
    const list = this.#idle.get(bytes);
    const buffer = list?.pop();
    if (list?.length === 0) this.#idle.delete(bytes);
    if (buffer === undefined) return null;
    this.#stored.delete(buffer);
    const cost = bytes + ENTRY_OVERHEAD;
    this.#bytes -= cost;
    this.#memory.release(cost);
    if (buffer.byteLength !== bytes) return null;
    return buffer;
  }

  /** Offers an unshared, non-transferred internal scratch buffer back to the pool. */
  give(buffer: ArrayBufferLike | null | undefined): void {
    if (
      this.#closed ||
      !(buffer instanceof ArrayBuffer) ||
      this.#stored.has(buffer) ||
      buffer.byteLength < SCRATCH_POOL_MIN_BYTES ||
      buffer.byteLength > SCRATCH_POOL_MAX_BYTES ||
      (buffer as ArrayBuffer & { readonly resizable?: boolean }).resizable === true
    )
      return;
    const size = buffer.byteLength;
    const cost = size + ENTRY_OVERHEAD;
    if (this.#bytes + cost > this.capBytes || !this.#memory.charge(cost)) return;
    this.#stored.add(buffer);
    const list = this.#idle.get(size);
    if (list === undefined) this.#idle.set(size, [buffer]);
    else list.push(buffer);
    this.#bytes += cost;
  }

  /** Offers every standalone `ArrayBuffer` owned by a non-transferred `FlatVector`. */
  giveVectorBuffers(vector: FlatVector): void {
    if (vector.validity !== null) this.give(vector.validity.buffer);
    const data = vector.data;
    switch (data.layout) {
      case "bool":
      case "i32":
      case "f32":
      case "f64":
        this.give(data.values.buffer);
        break;
      case "int64":
        this.give(data.values.values.buffer);
        break;
      case "fixed16":
        this.give(data.bytes.buffer);
        break;
      case "varlen":
        this.give(data.bytes.buffer);
        this.give(data.offsets.buffer);
        break;
      case "interval":
        this.give(data.months.buffer);
        this.give(data.days.buffer);
        this.give(data.micros.values.buffer);
        break;
      case "decimal":
        if (data.scales !== null) this.give(data.scales.buffer);
        if (data.specials !== null) this.give(data.specials.buffer);
        if (data.coefficients.repr === "int128") this.give(data.coefficients.limbs.buffer);
        else if (data.coefficients.repr !== "wide") this.give(data.coefficients.values.buffer);
        break;
    }
  }

  #evictIdle(bytes: number): number {
    let freed = 0;
    for (const [size, list] of this.#idle) {
      while (list.length > 0 && freed < bytes) {
        const buffer = list.pop();
        if (buffer === undefined) break;
        this.#stored.delete(buffer);
        const cost = size + ENTRY_OVERHEAD;
        freed += cost;
        this.#bytes -= cost;
        this.#memory.release(cost);
      }
      if (list.length === 0) this.#idle.delete(size);
      if (freed >= bytes) break;
    }
    return freed;
  }

  evict(bytes: number): number {
    return this.#evictIdle(bytes);
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (poolsByGovernor.get(this.#governor) === this) poolsByGovernor.delete(this.#governor);
    this.#evictIdle(Infinity);
    this.#memory.unregister?.();
  }
}
