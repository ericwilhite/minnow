/**
 * Reading ahead (read-ahead.ts) against its contract: it is optional, its memory is exactly what
 * `admit` gave for as long as anything uses it, and what it lends outlives it.
 */
import { describe, expect, it } from "vitest";
import {
  type BlobRef,
  type ByteBudget,
  type ExtentReader,
  ReadDeniedError,
} from "../storage/extents.js";
import { MAX_SLAB } from "../storage/slabs.js";
import { UNLIMITED } from "./memory-extents.js";
import { type AheadBudget, ReadAhead } from "./read-ahead.js";

const KIB = 1024;

function blobs(count: number, length: number): BlobRef[] {
  return Array.from({ length: count }, (_, k) => ({
    extent: { offset: 0, length: count * length },
    offset: k * length,
    length,
    checksum: k,
  }));
}

/** A store whose reads return views of one slab, as a read past the page cache does. */
function store() {
  const reads: number[] = [];
  let live = 0;
  let gate: Promise<void> = Promise.resolve();
  const space: ExtentReader = {
    peek: () => null,
    async read(refs, { budget }) {
      const total = refs.reduce((sum, ref) => sum + ref.length, 0);
      if (!budget.allocate(total)) throw new ReadDeniedError(total);
      reads.push(refs.length);
      live += total;
      await gate;
      const slab = new Uint8Array(total);
      let at = 0;
      const bytes = refs.map((ref) => {
        const view = slab.subarray(at, (at += ref.length));
        view.fill(ref.checksum);
        return view;
      });
      return {
        bytes,
        release() {
          live -= total;
          budget.free(total);
        },
      };
    },
  };
  return {
    space,
    reads,
    live: () => live,
    hold: () => {
      let open = (): void => undefined;
      gate = new Promise((resolve) => (open = resolve));
      return open;
    },
  };
}

/** Room for `room` bytes at a time. */
function memory(room: number) {
  const asked: number[] = [];
  const state = { asked, used: 0 };
  const admit = (bytes: number): AheadBudget | null => {
    asked.push(bytes);
    if (state.used + bytes > room) return null;
    state.used += bytes;
    let left = bytes;
    return {
      allocate: (need) => need <= left && ((left -= need), true),
      free: (back) => {
        left += back;
      },
      close: () => {
        expect(left, "closed with a lease on it").toBe(bytes);
        state.used -= bytes;
      },
    };
  };
  return { state, admit };
}

const signal = new AbortController().signal;

describe("ReadAhead", () => {
  it("reads up to one slab at once, then serves each blob without a read", async () => {
    const { space, reads } = store();
    const { state, admit } = memory(Infinity);
    const ahead = new ReadAhead(space, { signal, admit });
    const refs = blobs(20, 64 * KIB);
    await ahead.read(() => refs);
    expect(reads).toEqual([MAX_SLAB / (64 * KIB)]);
    expect(state.used).toBe(MAX_SLAB);
    expect(refs.map((ref) => ahead.misses(ref)).indexOf(true)).toBe(16);
    expect(ahead.lease(refs.slice(3, 5), UNLIMITED)?.bytes.map((bytes) => bytes[0])).toEqual([
      3, 4,
    ]);
    // Not all of them held: the caller reads.
    expect(ahead.lease(refs.slice(15, 17), UNLIMITED)).toBeNull();
    ahead.drop();
    expect(state.used).toBe(0);
    expect(ahead.held).toBe(false);
  });

  it("asks for less after a refusal, then for nothing, and never fails for want of memory", async () => {
    const { space, reads } = store();
    const refs = blobs(16, 64 * KIB);
    const some = memory(300 * KIB);
    const ahead = new ReadAhead(space, { signal, admit: some.admit });
    await ahead.read(() => refs);
    expect(some.state.asked).toEqual([1024 * KIB, 512 * KIB, 256 * KIB]);
    expect(reads).toEqual([4]);
    // The next read tries twice what was granted, not a whole slab again.
    await ahead.read(() => refs.slice(8));
    expect(some.state.asked.slice(3)).toEqual([512 * KIB, 256 * KIB]);
    ahead.drop();

    const none = memory(0);
    const refused = new ReadAhead(space, { signal, admit: none.admit });
    await refused.read(() => refs);
    expect(none.state.asked).toEqual([1024 * KIB, 512 * KIB, 256 * KIB, 128 * KIB]);
    await refused.read(() => refs);
    expect(none.state.asked.slice(4), "a little again").toEqual([128 * KIB]);
    expect(refused.held).toBe(false);
    expect(reads).toHaveLength(2);
  });

  it("reads whole slabs again once memory is free again", async () => {
    const { space, reads } = store();
    const refs = blobs(16, 64 * KIB);
    const few = memory(150 * KIB),
      all = memory(Infinity);
    let now = few;
    const ahead = new ReadAhead(space, { signal, admit: (bytes) => now.admit(bytes) });
    await ahead.read(() => refs);
    now = all;
    for (let k = 0; k < 4; k++) await ahead.read(() => refs);
    expect(reads).toEqual([2, 4, 8, 16, 16]);
    ahead.drop();
    expect(few.state.used + all.state.used).toBe(0);
  });

  it("gives its memory back when asked, or once the read into it settles", async () => {
    const { space, hold, live } = store();
    const { state, admit } = memory(Infinity);
    const ahead = new ReadAhead(space, { signal, admit });
    const refs = blobs(4, 64 * KIB);
    await ahead.read(() => refs);
    ahead.giveBack();
    expect(state.used).toBe(0);
    const open = hold();
    const reading = ahead.read(() => refs);
    ahead.giveBack();
    expect(state.used).toBe(256 * KIB);
    open();
    await reading;
    expect(ahead.held).toBe(false);
    expect(live()).toBe(0);
    expect(state.used).toBe(0);
    // Only that read was asked for.
    await ahead.read(() => refs);
    expect(ahead.held).toBe(true);
    ahead.drop();
  });

  it("leaves a single missing blob to its caller", async () => {
    const { space, reads } = store();
    const { state, admit } = memory(Infinity);
    const ahead = new ReadAhead(space, { signal, admit });
    await ahead.read(() => blobs(1, KIB));
    expect(reads).toEqual([]);
    expect(state.asked).toEqual([]);
  });

  it("charges what it lends to the borrower, and lends bytes that do not keep its slab", async () => {
    const { space, live } = store();
    const { state, admit } = memory(Infinity);
    const ahead = new ReadAhead(space, { signal, admit, retain: false });
    const refs = blobs(8, 64 * KIB);
    await ahead.read(() => refs);
    let used = 0;
    const budget: ByteBudget = {
      allocate: (bytes) => used + bytes <= 100 * KIB && ((used += bytes), true),
      free: (bytes) => {
        used -= bytes;
      },
    };
    const [first] = refs;
    if (first === undefined) throw new Error("no blob");
    expect(ahead.peek(first)?.buffer.byteLength).toBe(64 * KIB);
    const lease = ahead.lease([first, first], budget);
    expect(used, "a repeated ref is charged once").toBe(64 * KIB);
    expect(() => ahead.lease(refs.slice(1, 2), budget)).toThrow(ReadDeniedError);
    ahead.drop();
    expect(live()).toBe(0);
    expect(state.used).toBe(0);
    expect(lease?.bytes[0]?.buffer.byteLength).toBe(64 * KIB);
    lease?.release();
    lease?.release();
    expect(used).toBe(0);
  });

  it("keeps a read in flight charged until it settles, then lets go of it", async () => {
    const { space, hold, live } = store();
    const { state, admit } = memory(Infinity);
    const ahead = new ReadAhead(space, { signal, admit });
    const open = hold();
    const reading = ahead.read(() => blobs(4, 64 * KIB));
    // Its caller stopped waiting.
    ahead.drop();
    expect(state.used).toBe(256 * KIB);
    expect(ahead.held).toBe(false);
    open();
    await reading;
    ahead.drop();
    expect(live()).toBe(0);
    expect(state.used).toBe(0);
  });

  it("passes on any other failure and holds nothing", async () => {
    const { state, admit } = memory(Infinity);
    const failure = new Error("the store failed");
    const ahead = new ReadAhead(
      { peek: () => null, read: () => Promise.reject(failure) },
      { signal, admit },
    );
    await expect(ahead.read(() => blobs(4, KIB))).rejects.toBe(failure);
    expect(state.used).toBe(0);
  });

  it("reads each missing blob once when wanted() names duplicates and counts it once toward the slab limit", async () => {
    const { space, reads } = store();
    const { state, admit } = memory(Infinity);
    const ahead = new ReadAhead(space, { signal, admit });
    const refs = blobs(4, 256 * KIB);
    const [a, b, c, d] = refs;
    if (!a || !b || !c || !d) throw new Error("missing refs");
    await ahead.read(() => [a, b, a, b, c, d, c]);
    // 4 distinct 256 KiB blobs = 1 MiB (MAX_SLAB); counting duplicates would truncate before d.
    expect(reads).toEqual([4]);
    expect(state.asked).toEqual([MAX_SLAB]);
    for (const ref of refs) expect(ahead.peek(ref)).not.toBeNull();
    ahead.drop();
    expect(state.used).toBe(0);
  });
});
