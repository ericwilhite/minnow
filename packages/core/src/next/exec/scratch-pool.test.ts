/**
 * Unit tests for `ScratchBufferPool`: governor accounting, eviction, `baseGovernor` lookup
 * through `PreparationGovernor`, duplicate/invalid buffer guards, and cleanup on `close()`.
 */
import { describe, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import type { FlatVector } from "../vector/vector.js";
import { preparationGovernor } from "./preparation.js";
import {
  SCRATCH_POOL_MAX_BYTES,
  SCRATCH_POOL_MIN_BYTES,
  ScratchBufferPool,
  scratchCapacity,
  scratchPoolFor,
} from "./scratch-pool.js";

describe("ScratchBufferPool", () => {
  it("charges the governor, resolves through PreparationGovernor, and frees all bytes on close", () => {
    const governor = new Governor(64 << 20);
    const pool = new ScratchBufferPool(governor, 1 << 20);
    const prep = preparationGovernor(governor);
    if (prep === null) throw new Error("expected preparationGovernor");

    expect(scratchPoolFor(governor)).toBe(pool);
    expect(scratchPoolFor(prep)).toBe(pool);
    expect(pool.evictableBytes).toBe(0);
    expect(pool.oldestUnusedAt).toBeUndefined();

    const buf = new ArrayBuffer(16384);
    pool.give(buf);
    expect(pool.evictableBytes).toBeGreaterThanOrEqual(16384);
    expect(governor.usedBytes).toBe(pool.evictableBytes);
    expect(pool.oldestUnusedAt).toBe(0);

    // Duplicate offer of the same buffer is ignored.
    const chargedBefore = pool.evictableBytes;
    pool.give(buf);
    expect(pool.evictableBytes).toBe(chargedBefore);

    // Taking the exact size returns the same buffer and releases its cache charge.
    const taken = pool.takeExact(16384);
    expect(taken).toBe(buf);
    expect(pool.evictableBytes).toBe(0);
    expect(governor.usedBytes).toBe(0);
    expect(pool.takeExact(16384)).toBeNull();

    // Re-offering and closing unregisters and releases every charged byte.
    pool.give(buf);
    expect(governor.usedBytes).toBeGreaterThan(0);
    pool.close();
    expect(pool.evictableBytes).toBe(0);
    expect(governor.usedBytes).toBe(0);
    expect(scratchPoolFor(governor)).toBeNull();
    expect(scratchPoolFor(prep)).toBeNull();

    // Closed pool ignores further offers and takes.
    pool.give(new ArrayBuffer(16384));
    expect(pool.evictableBytes).toBe(0);
    expect(pool.takeExact(16384)).toBeNull();
  });

  it("drops buffers past its cap in O(1) and evicts on governor demand", () => {
    const governor = new Governor(32 << 20);
    // Enough for two 8 KiB buffers + entry overhead, not three.
    const pool = new ScratchBufferPool(governor, 20_000);
    const a = new ArrayBuffer(8192);
    const b = new ArrayBuffer(8192);
    const c = new ArrayBuffer(8192);

    pool.give(a);
    pool.give(b);
    const charged = pool.evictableBytes;
    pool.give(c);
    expect(pool.evictableBytes).toBe(charged);

    const freed = pool.evict(8192);
    expect(freed).toBeGreaterThanOrEqual(8192);
    expect(pool.evictableBytes).toBeLessThan(charged);
    expect(pool.evictableBytes).toBeGreaterThan(0);

    pool.evict(Infinity);
    expect(pool.evictableBytes).toBe(0);
    expect(governor.usedBytes).toBe(0);
    pool.close();
  });

  it("rejects out-of-range, null, SharedArrayBuffer, resizable, and detached buffers", () => {
    const governor = new Governor(32 << 20);
    const pool = new ScratchBufferPool(governor, 2 << 20);

    pool.give(null);
    pool.give(undefined);
    pool.give(new ArrayBuffer(SCRATCH_POOL_MIN_BYTES - 1));
    pool.give(new ArrayBuffer(SCRATCH_POOL_MAX_BYTES + 4096));
    if (typeof SharedArrayBuffer !== "undefined") {
      pool.give(new SharedArrayBuffer(8192));
    }
    const ResizableCtor = ArrayBuffer as new (
      byteLength: number,
      options?: { maxByteLength: number },
    ) => ArrayBuffer;
    const resizable = new ResizableCtor(8192, { maxByteLength: 16384 });
    pool.give(resizable);
    expect(pool.evictableBytes).toBe(0);

    // Detached buffers (e.g. transferred via postMessage) have byteLength 0 and are rejected.
    const buf = new ArrayBuffer(8192);
    const detached = (buf as ArrayBuffer & { transfer(): ArrayBuffer }).transfer();
    expect(buf.byteLength).toBe(0);
    pool.give(buf);
    expect(pool.evictableBytes).toBe(0);

    // Valid non-detached buffer succeeds.
    pool.give(detached);
    expect(pool.takeExact(8192)).toBe(detached);
    pool.close();
  });

  it("pools every standalone ArrayBuffer owned by a FlatVector via giveVectorBuffers", () => {
    const governor = new Governor(32 << 20);
    const pool = new ScratchBufferPool(governor, 1 << 20);
    const bytes = new Uint8Array(16384);
    const offsets = new Int32Array(2049);
    const vec: FlatVector = {
      form: "flat",
      type: { kind: "text" },
      length: 2048,
      validity: null,
      data: { layout: "varlen", bytes, offsets },
    };
    pool.giveVectorBuffers(vec);
    expect(pool.takeExact(16384)).toBe(bytes.buffer);
    expect(pool.takeExact(2049 * 4)).toBe(offsets.buffer);
    expect(pool.evictableBytes).toBe(0);
    expect(scratchCapacity(100)).toBe(SCRATCH_POOL_MIN_BYTES);
    expect(scratchCapacity(20000)).toBeGreaterThanOrEqual(20000);
    pool.close();
  });
});
