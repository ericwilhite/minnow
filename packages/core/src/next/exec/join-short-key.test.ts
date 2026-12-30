/** Short byte keys: byte equality and charged bounded work, independent of generator dispatch.
 * Authority: join-keys.ts SQL equality contract and KeyWork's spend-before-progress rule.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, JOIN_SHORT_KEY_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import * as hashing from "../hash/xxhash32.js";
import { XxHash32Stream } from "../hash/xxhash32.js";
import { ColumnStore } from "./column-store.js";
import { TEXT, batchesOf, vectorOf, type Row } from "./join-fixtures.js";
import {
  HASH_SEED,
  LONG_KEY_BYTES,
  KeyLayout,
  KeyScratch,
  KeyWork,
  extractKeys,
  extractKeysJob,
  shortKeyCompare,
  shortKeyCompareView,
} from "./join-keys.js";
import { JoinTable } from "./join-table.js";
import { TaskClock } from "./pipeline.js";
import { Slice } from "./slices.js";
import type { Vector } from "../vector/vector.js";

const encoder = new TextEncoder();
const reach = createReach("b9-short-join-keys", JOIN_SHORT_KEY_REACH);
function ledger() {
  let bytes = 0;
  return {
    allocate(n: number) {
      bytes += n;
      return true;
    },
    free(n: number) {
      bytes -= n;
      expect(bytes).toBeGreaterThanOrEqual(0);
    },
    get bytes() {
      return bytes;
    },
  };
}
/** The same logical key bytes at nonzero buffer and offset bases. */
function shifted(vector: Vector, salt: number): Vector {
  if (vector.form === "constant") throw Error("Fixture expects flat/dictionary");
  const flat = vector.form === "dictionary" ? vector.dictionary : vector;
  if (flat.data.layout !== "varlen") throw Error("Fixture expects bytes");
  const byteOffset = (salt % 15) + 1,
    base = salt % 7;
  const backing = new Uint8Array(byteOffset + base + flat.data.bytes.length + 3);
  backing.set(flat.data.bytes, byteOffset + base);
  const changed = {
    ...flat,
    data: {
      ...flat.data,
      bytes: backing.subarray(byteOffset, byteOffset + base + flat.data.bytes.length),
      offsets: flat.data.offsets.map((value) => value + base),
    },
  };
  return vector.form === "dictionary" ? { ...vector, dictionary: changed } : changed;
}
function run<T>(job: Generator<Promise<void> | void, T, void>, work: KeyWork, slice: Slice) {
  let yields = 0,
    max = 0;
  for (;;) {
    const before = work.total;
    const step = job.next();
    max = Math.max(max, work.total - before);
    if (step.done === true) return { value: step.value, yields, max };
    yields++;
    slice.clock.begin();
  }
}

it("generated boundary keys keep exact hashes, row IDs and dictionary-local values", () => {
  const viewed = vi.spyOn(hashing, "xxHash32View");
  try {
    for (const seed of seedsFor("b9-short-join-extract", [0xb9f71, 0xb9f72]))
      fc.assert(
        fc.property(fc.boolean(), fc.integer({ min: 0, max: 255 }), (dictionary, salt) => {
          reach.beginHistory();
          const values = [
            "",
            "a",
            "x".repeat(63),
            "x".repeat(64),
            "x".repeat(65),
            "y".repeat(80),
            "é".repeat(32),
            `tail${String(salt)}`,
            null,
          ];
          const viewBefore = viewed.mock.calls.length;
          const vector = shifted(vectorOf(TEXT, values, { dictionary }), salt);
          const ids = Int32Array.from(values, (_, i) => values.length - i - 1);
          const layout = new KeyLayout([TEXT], [false]);
          const charged = ledger();
          const scratch = new KeyScratch(layout, values.length, charged);
          const sync = new KeyScratch(layout, values.length, charged);
          const slice = new Slice(0, new TaskClock(() => performance.now()));
          const work = new KeyWork(1);
          extractKeys([vector], ids, 0, values.length, sync);
          const out = run(
            extractKeysJob([vector], ids, 0, values.length, scratch, work, slice, new Map()),
            work,
            slice,
          );
          expect(out.value).toBe(values.length);
          let byteWork = 0;
          for (let k = 0; k < values.length; k++) {
            const v = values[ids[k] ?? 0];
            const bytes = encoder.encode(v ?? "");
            const expected = v === null ? 0 : hashing.xxHash32(bytes, HASH_SEED);
            expect(scratch.hashes[k]).toBe(expected);
            expect(scratch.hashes[k]).toBe(sync.hashes[k]);
            expect(scratch.hashes2[k]).toBe(sync.hashes2[k]);
            if (v !== null) byteWork += bytes.length * (bytes.length > LONG_KEY_BYTES ? 2 : 1);
          }
          // Each dictionary entry occurs once here; equal local codes in a later vector
          // are deliberately different values and must not reuse this vector's memo.
          const other = shifted(
            vectorOf(
              TEXT,
              values.map((v) => (v === null ? null : v + "z")),
              { dictionary },
            ),
            salt + 9,
          );
          const otherWork = new KeyWork(1);
          run(
            extractKeysJob([other], ids, 0, values.length, sync, otherWork, slice, new Map()),
            otherWork,
            slice,
          );
          expect(sync.hashes[values.length - 1]).not.toBe(scratch.hashes[values.length - 1]);
          expect(work.total).toBe(byteWork);
          expect(out.yields).toBeGreaterThan(0);
          for (const s of [
            "empty",
            "one byte",
            "63 bytes",
            "64 bytes",
            "65 bytes",
            "long fallback",
            "reordered selection",
            "due hash yield",
          ] as const)
            reach.reach(s);
          reach.reach(dictionary ? "dictionary" : "flat");
          expect(viewed.mock.calls.length).toBeGreaterThan(viewBefore);
          reach.reach("view hash");
          reach.reach("source byte offset");
          if (salt % 7 > 0) reach.reach("source offset base");
          charged.free(2 * KeyScratch.bytes(layout, values.length));
          expect(charged.bytes).toBe(0);
          reach.reach("zero charges");
        }),
        {
          seed,
          numRuns: 24,
          examples: [
            [false, 0],
            [true, 255],
          ],
        },
      );
  } finally {
    viewed.mockRestore();
  }
}, 60_000);

it("forced short-key collisions preserve duplicate heads and exact comparison work before progress", () => {
  const one = vi.spyOn(hashing, "xxHash32").mockReturnValue(42);
  const viewed = vi.spyOn(hashing, "xxHash32View").mockReturnValue(42);
  const digest = vi.spyOn(XxHash32Stream.prototype, "digest").mockReturnValue(42);
  try {
    for (const seed of seedsFor("b9-short-join-collisions", [0xb9f73, 0xb9f74]))
      fc.assert(
        fc.property(fc.constantFrom(1, 31, 63, 64, 65, 80), fc.boolean(), (length, dictionary) => {
          reach.beginHistory();
          const key = (last: string) => "x".repeat(length - 1) + last;
          // Same length and hash, differing only in their final byte. Two build rows
          // of each value; head is the last row, next is the preceding duplicate.
          const rows: Row[] = [[key("a")], [key("a")], [key("b")], [key("b")]];
          const charged = ledger();
          const store = new ColumnStore([TEXT], charged);
          for (const batch of batchesOf([TEXT], rows, { dictionary }))
            expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
          const layout = new KeyLayout([TEXT], [false]);
          const scratch = new KeyScratch(layout, 2048, charged);
          const slice = new Slice(0, new TaskClock(() => performance.now()));
          const buildWork = new KeyWork(1);
          const built = run(
            JoinTable.buildJob(store, [0], layout, 0, charged, scratch, slice, {}, buildWork),
            buildWork,
            slice,
          );
          const table = built.value;
          if (table === null) throw Error("table was not funded");
          const probe = vectorOf(TEXT, [key("a"), key("b"), key("c"), key("a") + "z"], {
            dictionary,
          });
          const work = new KeyWork(1);
          extractKeys([probe], null, 0, 4, scratch);
          const heads = new Int32Array(4);
          const found = run(table.lookupJob(scratch, 4, heads, work, slice), work, slice);
          expect([...heads]).toEqual([2, 4, 0, 0]);
          expect(table.next?.[1]).toBe(1);
          expect(table.next?.[3]).toBe(3);
          expect(found.value).toBe(2);
          // Successful a compares one slot; successful b compares two; missing c
          // compares two. The fourth probe has a different length and spends no
          // compared bytes. Every rejected slot spends its 12-byte cursor work.
          expect(work.total).toBe(5 * length + 5 * 12);
          expect(found.yields).toBeGreaterThan(0);
          expect(found.max).toBeLessThanOrEqual(8192 + 64);
          reach.reach("collision mismatch");
          reach.reach("duplicate chain");
          reach.reach("due comparison yield");
          table.close();
          store.close();
          charged.free(KeyScratch.bytes(layout, 2048));
          expect(charged.bytes).toBe(0);
          reach.reach("zero charges");
        }),
        {
          seed,
          numRuns: 24,
          examples: [
            [64, false],
            [65, true],
          ],
        },
      );
  } finally {
    viewed.mockRestore();
    one.mockRestore();
    digest.mockRestore();
  }
  reach.assertReached();
}, 60_000);

it("shortKeyCompareView matches shortKeyCompare at every length, byteOffset, and mismatch position", () => {
  const lengths = [0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 31, 32, 36, 63, 64];
  for (const length of lengths) {
    for (let aOff = 0; aOff < 4; aOff++) {
      const bOff = (aOff + 3) % 4;
      const aBuf = new Uint8Array(aOff + length + 8);
      const bBuf = new Uint8Array(bOff + length + 8);
      aBuf.fill(0xaa);
      bBuf.fill(0x55);
      for (let i = 0; i < length; i++) {
        const byte = (i * 37 + length * 13 + 7) & 0xff;
        aBuf[aOff + i] = byte;
        bBuf[bOff + i] = byte;
      }
      const aSub = aBuf.subarray(aOff, aOff + length + 2);
      const bSub = bBuf.subarray(bOff, bOff + length + 2);
      const aView = new DataView(aSub.buffer, aSub.byteOffset, aSub.byteLength);
      const bView = new DataView(bSub.buffer, bSub.byteOffset, bSub.byteLength);
      expect(shortKeyCompareView(aView, aSub, 0, bView, bSub, 0, length)).toBe(length);
      expect(shortKeyCompareView(aView, aSub, 0, bView, bSub, 0, length)).toBe(
        shortKeyCompare(aSub, 0, bSub, 0, length),
      );
      for (let pos = 0; pos < length; pos++) {
        const orig = bSub[pos] ?? 0;
        bSub[pos] = orig ^ 0x01;
        const expected = shortKeyCompare(aSub, 0, bSub, 0, length);
        expect(expected).toBe(-(pos + 1));
        expect(shortKeyCompareView(aView, aSub, 0, bView, bSub, 0, length)).toBe(expected);
        bSub[pos] = orig;
      }
    }
  }
});

it("short-only raw tables use compact 2-word slots and preserve exact lookup/yield across levels", () => {
  const layout = new KeyLayout([TEXT], [false]);
  const keys = Array.from({ length: 40 }, (_, i) =>
    i === 0
      ? ""
      : i === 1
        ? "x".repeat(LONG_KEY_BYTES)
        : `a279398b-c2ee-4000-e4a1-${String(i).padStart(12, "0")}`,
  );
  for (const level of [0, 1, 2]) {
    const charged = ledger();
    const store = new ColumnStore([TEXT], charged);
    for (const batch of batchesOf(
      [TEXT],
      keys.map((k): Row => [k]),
      { batchRows: 13 },
    ))
      expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
    const scratch = new KeyScratch(layout, 2048, charged);
    const table = JoinTable.build(store, [0], layout, level, charged, scratch);
    if (table === null) throw Error("table was not funded");
    // 40 rows -> capacity 64; compact 2-word slots (512 B) + 1 cached DataView (64 B) = 576 B.
    expect(table.retainedBytes).toBe(64 * 2 * 4 + 64);
    const probeValues: Array<string | null> = [
      keys[0] ?? "",
      keys[1] ?? "",
      keys[17] ?? "",
      "x".repeat(LONG_KEY_BYTES + 1),
      "missing-key-value-000000000000000000",
      null,
      keys[39] ?? "",
    ];
    const probe = shifted(vectorOf(TEXT, probeValues), level + 3);
    const slice = new Slice(0, new TaskClock(() => performance.now()));
    const refWork = new KeyWork(256 * 1024);
    const refHeads = new Int32Array(probeValues.length);
    run(
      extractKeysJob([probe], null, 0, probeValues.length, scratch, refWork, slice),
      refWork,
      slice,
    );
    const refMatched = run(
      table.lookupJob(scratch, probeValues.length, refHeads, refWork, slice),
      refWork,
      slice,
    ).value;
    expect(refMatched).toBe(4);
    expect([...refHeads]).toEqual([1, 2, 18, 0, 0, 0, 40]);

    // Same lookup with tight step=32 budget must yield and return identical heads & total work.
    const tightWork = new KeyWork(32);
    const tightHeads = new Int32Array(probeValues.length);
    const ext = run(
      extractKeysJob([probe], null, 0, probeValues.length, scratch, tightWork, slice),
      tightWork,
      slice,
    );
    expect(ext.yields).toBeGreaterThan(0);
    const lk = run(
      table.lookupJob(scratch, probeValues.length, tightHeads, tightWork, slice),
      tightWork,
      slice,
    );
    expect(lk.yields).toBeGreaterThan(0);
    expect(lk.value).toBe(refMatched);
    expect([...tightHeads]).toEqual([...refHeads]);
    expect(tightWork.total).toBe(refWork.total);

    table.close();
    store.close();
    charged.free(KeyScratch.bytes(layout, 2048));
    expect(charged.bytes).toBe(0);
  }
});

it("windowed touch insertRawSync and lookupRawSync resume cleanly across forced yields", () => {
  // 45,000 build rows -> capacity 65,536 * 2 * 4 = 512 KiB -> activates #touch + 64-row window.
  const buildCount = 45_000;
  const buildKeys: string[] = [];
  const rows: Row[] = [];
  for (let i = 0; i < buildCount; i++) {
    const key = `k-${String(i).padStart(8, "0")}-abcdef0123456789`;
    buildKeys.push(key);
    rows.push([key]);
  }
  const charged = ledger();
  const store = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf([TEXT], rows, { batchRows: 2048 }))
    expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);

  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 2048, charged);
  const slice = new Slice(0, new TaskClock(() => performance.now()));
  const buildWork = new KeyWork(16 * 1024);
  const built = run(
    JoinTable.buildJob(store, [0], layout, 0, charged, scratch, slice, {}, buildWork),
    buildWork,
    slice,
  );
  expect(built.value).not.toBeNull();
  expect(built.yields).toBeGreaterThan(5);
  const table = built.value;
  if (table === null) throw new Error("table was not funded");
  // 45,000 rows -> capacity 65,536 * 2 * 4 (512 KiB) + 22 chunks * 64 B cached DataViews.
  expect(table.retainedBytes).toBe(65_536 * 2 * 4 + store.chunkCount * 64);

  const probeKeys: Array<string | null> = [];
  for (let i = 0; i < 256; i++) {
    if (i % 16 === 0) probeKeys.push(null);
    else if (i % 16 === 1) probeKeys.push("z".repeat(80));
    else if (i % 2 === 0) probeKeys.push(buildKeys[(i * 137) % buildCount] ?? "");
    else probeKeys.push(`miss-${String(i)}-0123456789abcdef`);
  }
  const probeVec = vectorOf(TEXT, probeKeys);

  const refScratch = new KeyScratch(layout, 256, charged);
  extractKeys([probeVec], null, 0, 256, refScratch, true);
  const refHeads = new Int32Array(256);
  const refMatched = table.lookup(refScratch, 256, refHeads);

  const tightWork = new KeyWork(256);
  const ext = run(
    extractKeysJob([probeVec], null, 0, 256, scratch, tightWork, slice),
    tightWork,
    slice,
  );
  expect(ext.yields).toBeGreaterThan(1);
  const slicedHeads = new Int32Array(256);
  const lk = run(table.lookupJob(scratch, 256, slicedHeads, tightWork, slice), tightWork, slice);
  expect(lk.yields).toBeGreaterThan(1);
  expect(lk.value).toBe(refMatched);
  expect([...slicedHeads]).toEqual([...refHeads]);

  table.close();
  store.close();
  charged.free(KeyScratch.bytes(layout, 2048));
  charged.free(KeyScratch.bytes(layout, 256));
  expect(charged.bytes).toBe(0);
});

it("mixed >=512 KiB 3-word table handles all-long probe batch in linear hash reads", () => {
  // 24,577 build rows with one >64B key -> capacity 65,536 * 3 * 4 = 768 KiB (>= 512 KiB).
  const buildCount = 24_577;
  const rows: Row[] = [];
  for (let i = 0; i < buildCount; i++) {
    rows.push([i === 0 ? "L".repeat(80) : `s-${String(i).padStart(7, "0")}`]);
  }
  const charged = ledger();
  const store = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf([TEXT], rows, { batchRows: 2048 }))
    expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);

  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 2048, charged);
  const slice = new Slice(1000, new TaskClock(() => 0));
  const work = new KeyWork(1 << 20);
  const table = run(
    JoinTable.buildJob(store, [0], layout, 0, charged, scratch, slice, {}, work),
    work,
    slice,
  ).value;
  if (table === null) throw new Error("table was not funded");

  const probeKeys = Array.from({ length: 2048 }, (_, i) => `${"M".repeat(70)}${String(i)}`);
  const probeVec = vectorOf(TEXT, probeKeys);
  run(extractKeysJob([probeVec], null, 0, 2048, scratch, work, slice), work, slice);

  let hashReads = 0;
  const realHashes = scratch.hashes;
  const proxyHashes = new Proxy(realHashes, {
    get(target, prop, receiver) {
      if (typeof prop === "string" && /^\d+$/.test(prop)) hashReads++;
      return Reflect.get(target, prop, receiver) as unknown;
    },
  });
  Object.defineProperty(scratch, "hashes", { value: proxyHashes, configurable: true });
  try {
    const heads = new Int32Array(2048);
    const res = run(table.lookupJob(scratch, 2048, heads, work, slice), work, slice);
    expect(res.value).toBe(0);
    // Touch runs at most once (2048 reads) plus 1 read per row = 4096, never quadratic (~2.1M).
    expect(hashReads).toBeLessThanOrEqual(8192);
  } finally {
    Object.defineProperty(scratch, "hashes", { value: realHashes, configurable: true });
    table.close();
    store.close();
    charged.free(KeyScratch.bytes(layout, 2048));
    expect(charged.bytes).toBe(0);
  }
});

it("first due buildJob step yields before visiting the last chunk", () => {
  const charged = ledger();
  const store = new ColumnStore([TEXT], charged, { chunkRows: 4 });
  const rows: Row[] = Array.from({ length: 48 }, (_, i) => [`k${String(i)}`]);
  for (const batch of batchesOf([TEXT], rows, { batchRows: 4 }))
    expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  expect(store.chunkCount).toBe(12);

  const visited = new Set<number>();
  const origChunk = store.chunk.bind(store);
  const spy = vi.spyOn(store, "chunk").mockImplementation((c, k) => {
    visited.add(k);
    return origChunk(c, k);
  });
  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 16, charged);
  const clock = new TaskClock(() => 0);
  const slice = new Slice(0, clock);
  const work = new KeyWork(1);
  try {
    const gen = JoinTable.buildJob(store, [0], layout, 0, charged, scratch, slice, {}, work);
    const first = gen.next();
    expect(first.done).toBe(false);
    expect(visited.has(0)).toBe(true);
    expect(visited.has(11)).toBe(false);
    let table: JoinTable | null = null;
    for (;;) {
      clock.begin();
      const step = gen.next();
      if (step.done) {
        table = step.value;
        break;
      }
    }
    expect(table).not.toBeNull();
    table?.close();
  } finally {
    spy.mockRestore();
    store.close();
    charged.free(KeyScratch.bytes(layout, 16));
    expect(charged.bytes).toBe(0);
  }
});

it("spends before publishing hashes/heads and preserves comparison work on duplicate-chain refusal", () => {
  const charged = ledger();
  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 8, charged);
  const clock = new TaskClock(() => 0);
  const slice = new Slice(0, clock);

  // 1. Extraction must not publish hash[0] before due yield.
  scratch.hashes[0] = 0xdead_beef;
  const extWork = new KeyWork(1);
  const extGen = extractKeysJob([vectorOf(TEXT, ["a", "b"])], null, 0, 2, scratch, extWork, slice);
  const extStep = extGen.next();
  expect(extStep.done).toBe(false);
  expect(scratch.hashes[0]).toBe(0xdead_beef);
  for (;;) {
    clock.begin();
    if (extGen.next().done) break;
  }
  expect(scratch.hashes[0]).not.toBe(0xdead_beef);

  // 2. Lookup must not publish head[0] before due yield; direct handoff preserves matched count.
  const store = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf([TEXT], [["a"], ["b"]]))
    expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  const buildSlice = new Slice(1000, new TaskClock(() => 0));
  const table = run(
    JoinTable.buildJob(store, [0], layout, 0, charged, scratch, buildSlice, {}, new KeyWork(1024)),
    new KeyWork(1024),
    buildSlice,
  ).value;
  if (table === null) throw new Error("table was not funded");

  const probeVec = vectorOf(TEXT, ["b", "b"]);
  run(
    extractKeysJob([probeVec], null, 0, 2, scratch, new KeyWork(1024), buildSlice),
    new KeyWork(1024),
    buildSlice,
  );
  const heads = new Int32Array([-1, -1]);
  const lkWork = new KeyWork(1);
  const lkRes = table.lookupRawSync(scratch, 0, 2, heads, lkWork, slice);
  expect(lkRes).toBe(-1);
  expect(heads[0]).toBe(-1);
  const lkGen = table.lookupRawJobFrom(scratch, 2, heads, lkWork, slice, 0, true);
  expect(lkGen.next().done).toBe(false);
  expect(heads[0]).toBe(-1);
  let totalMatched: number;
  for (;;) {
    clock.begin();
    const step = lkGen.next();
    if (step.done) {
      totalMatched = step.value;
      break;
    }
  }
  expect([...heads]).toEqual([2, 2]);
  expect(totalMatched).toBe(2);

  // 2b. Nonzero-prefix direct handoff: build ['b'], probe ['b', 'b'], KeyWork(2), Slice(0).
  //     Row 0 matches synchronously (heads = [1, -1]); continuation must return 2, not 1.
  const singleStore = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf([TEXT], [["b"]]))
    expect(singleStore.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  const singleTable = run(
    JoinTable.buildJob(
      singleStore,
      [0],
      layout,
      0,
      charged,
      scratch,
      buildSlice,
      {},
      new KeyWork(1024),
    ),
    new KeyWork(1024),
    buildSlice,
  ).value;
  if (singleTable === null) throw new Error("single table not funded");
  run(
    extractKeysJob([probeVec], null, 0, 2, scratch, new KeyWork(1024), buildSlice),
    new KeyWork(1024),
    buildSlice,
  );
  const prefixHeads = new Int32Array([-1, -1]);
  const prefixWork = new KeyWork(2);
  const prefixRes = singleTable.lookupRawSync(scratch, 0, 2, prefixHeads, prefixWork, slice);
  expect(prefixRes).toBe(-2);
  expect([...prefixHeads]).toEqual([1, -1]);
  const prefixGen = singleTable.lookupRawJobFrom(
    scratch,
    2,
    prefixHeads,
    prefixWork,
    slice,
    1,
    true,
  );
  expect(prefixGen.next().done).toBe(false);
  expect([...prefixHeads]).toEqual([1, -1]);
  let prefixMatched: number;
  for (;;) {
    clock.begin();
    const step = prefixGen.next();
    if (step.done) {
      prefixMatched = step.value;
      break;
    }
  }
  expect([...prefixHeads]).toEqual([1, 1]);
  expect(prefixMatched).toBe(2);
  singleTable.close();
  singleStore.close();

  table.close();
  store.close();

  // 3. Duplicate link must not publish before due yield, and refusing the 8-byte chain must not
  //    drop comparison work (total 3).
  const dupStore = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf([TEXT], [["a"], ["a"]]))
    expect(dupStore.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  let capHeld = 0;
  let linkAllocatedAtStep = -1;
  let stepNum = 0;
  // 2 rows -> capacity 4 * 2 * 4 = 32 B slots + 64 B view = 96 B; refuses 8 B next chain.
  const tightCharge = {
    allocate(n: number) {
      if (n === 8) {
        linkAllocatedAtStep = stepNum;
        return false;
      }
      capHeld += n;
      return true;
    },
    free(n: number) {
      capHeld -= n;
    },
  };
  const dupWork = new KeyWork(1);
  const dupClock = new TaskClock(() => 0);
  const dupSlice = new Slice(0, dupClock);
  const dupGen = JoinTable.buildJob(
    dupStore,
    [0],
    layout,
    0,
    tightCharge,
    scratch,
    dupSlice,
    {},
    dupWork,
  );
  let dupValue: JoinTable | null | undefined;
  let yieldedAtCompare = false;
  for (;;) {
    stepNum++;
    const step = dupGen.next();
    if (dupWork.total === 3 && !step.done) {
      yieldedAtCompare = true;
      expect(linkAllocatedAtStep).toBe(-1);
    }
    if (step.done) {
      dupValue = step.value;
      break;
    }
    dupClock.begin();
  }
  expect(yieldedAtCompare).toBe(true);
  expect(linkAllocatedAtStep).toBeGreaterThan(0);
  expect(dupValue).toBeNull();
  expect(dupWork.total).toBe(3);
  expect(capHeld).toBe(0);
  dupStore.close();

  charged.free(KeyScratch.bytes(layout, 8));
  expect(charged.bytes).toBe(0);
});

it("respects a slot-only cap without retaining unfunded DataViews", () => {
  const charged = ledger();
  const store = new ColumnStore([TEXT], charged, { chunkRows: 4 });
  const keys = Array.from({ length: 40 }, (_, i) => `key-${String(i).padStart(4, "0")}`);
  for (const batch of batchesOf(
    [TEXT],
    keys.map((k): Row => [k]),
    { batchRows: 4 },
  ))
    expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  expect(store.chunkCount).toBe(10);

  let held = 0;
  const slotOnlyCap = 64 * 2 * 4; // 512 B covers slots only, refuses 64 B DataViews.
  const capped = {
    allocate(n: number) {
      if (held + n > slotOnlyCap) return false;
      held += n;
      return true;
    },
    free(n: number) {
      held -= n;
    },
  };
  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 64, charged);
  const slice = new Slice(1000, new TaskClock(() => 0));
  const work = new KeyWork(1024);
  const table = run(
    JoinTable.buildJob(store, [0], layout, 0, capped, scratch, slice, {}, work),
    work,
    slice,
  ).value;
  if (table === null) throw new Error("slot-only cap should succeed without DataViews");
  expect(table.retainedBytes).toBe(slotOnlyCap);
  expect(held).toBe(slotOnlyCap);

  const probeVec = vectorOf(TEXT, [keys[0] ?? "", keys[39] ?? "", "missing"]);
  run(extractKeysJob([probeVec], null, 0, 3, scratch, work, slice), work, slice);
  const heads = new Int32Array(3);
  expect(run(table.lookupJob(scratch, 3, heads, work, slice), work, slice).value).toBe(2);
  expect([...heads]).toEqual([1, 40, 0]);

  table.close();
  expect(held).toBe(0);
  store.close();
  charged.free(KeyScratch.bytes(layout, 64));
  expect(charged.bytes).toBe(0);
});

it("empty flat extraction resets scratch count, unmatchable, and rawData", () => {
  const charged = ledger();
  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 8, charged);
  const slice = new Slice(1000, new TaskClock(() => 0));
  const work = new KeyWork(1024);

  const first = vectorOf(TEXT, [null]);
  run(extractKeysJob([first], null, 0, 1, scratch, work, slice), work, slice);
  expect(scratch.count).toBe(1);
  expect(scratch.unmatchable).toBe(1);
  const firstData = scratch.rawData;

  const second = vectorOf(TEXT, ["fresh"]);
  const done = run(extractKeysJob([second], null, 0, 0, scratch, work, slice), work, slice).value;
  expect(done).toBe(0);
  expect(scratch.count).toBe(0);
  expect(scratch.unmatchable).toBe(0);
  expect(scratch.rawData).not.toBe(firstData);

  charged.free(KeyScratch.bytes(layout, 8));
  expect(charged.bytes).toBe(0);
});

it("drops optional cached DataViews when duplicates need their budget (monotonic caps)", () => {
  const charged = ledger();
  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 64, charged);
  const slice = new Slice(1000, new TaskClock(() => 0));
  const work = new KeyWork(1024);

  // 4 identical 32-byte keys -> 64 B slots + 16 B next chain = 80 B mandatory (64 B view optional).
  // Must succeed monotonically at 112 B, 128 B (64 + 64 leaves 0 without drop), and 144 B.
  const k32 = "a".repeat(32);
  const store4 = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf([TEXT], [[k32], [k32], [k32], [k32]]))
    expect(store4.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  for (const cap of [112, 128, 144]) {
    let held = 0;
    const capped = {
      allocate(n: number) {
        if (held + n > cap) return false;
        held += n;
        return true;
      },
      free(n: number) {
        held -= n;
      },
    };
    const table = run(
      JoinTable.buildJob(store4, [0], layout, 0, capped, scratch, slice, {}, work),
      work,
      slice,
    ).value;
    expect(table, `cap=${String(cap)}`).not.toBeNull();
    expect(table?.next).not.toBeNull();
    table?.close();
    expect(held).toBe(0);
  }
  store4.close();

  // 32 identical 65-byte keys: JoinTable.estimateBytes (896 B) must fund the table without null.
  const k65 = "b".repeat(65);
  const store32 = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf(
    [TEXT],
    Array.from({ length: 32 }, (): Row => [k65]),
  ))
    expect(store32.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  const exactEstimate = JoinTable.estimateBytes(layout, 32);
  let held = 0;
  const exactCap = {
    allocate(n: number) {
      if (held + n > exactEstimate) return false;
      held += n;
      return true;
    },
    free(n: number) {
      held -= n;
    },
  };
  const table32 = run(
    JoinTable.buildJob(store32, [0], layout, 0, exactCap, scratch, slice, {}, work),
    work,
    slice,
  ).value;
  expect(table32).not.toBeNull();
  expect(table32?.retainedBytes).toBeLessThanOrEqual(exactEstimate);
  table32?.close();
  expect(held).toBe(0);
  store32.close();

  charged.free(KeyScratch.bytes(layout, 64));
  expect(charged.bytes).toBe(0);
});

it("all-long 65-byte batch constructs zero DataViews during extraction and lookup", () => {
  const charged = ledger();
  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 2048, charged);
  const slice = new Slice(1000, new TaskClock(() => 0));
  const work = new KeyWork(1 << 20);

  const keys = Array.from(
    { length: 2048 },
    (_, i) => `${"L".repeat(61)}${String(i).padStart(4, "0")}`,
  );
  const store = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf(
    [TEXT],
    keys.map((k): Row => [k]),
    { batchRows: 2048 },
  ))
    expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  const table = run(
    JoinTable.buildJob(store, [0], layout, 0, charged, scratch, slice, {}, work),
    work,
    slice,
  ).value;
  if (table === null) throw new Error("table not funded");

  const probeVec = vectorOf(TEXT, keys);
  let dataViewCalls = 0;
  const OrigDataView = globalThis.DataView;
  const CountingDataView = new Proxy(OrigDataView, {
    construct(target, args, newTarget) {
      dataViewCalls++;
      return Reflect.construct(target, args, newTarget) as object;
    },
  });
  globalThis.DataView = CountingDataView;
  try {
    run(extractKeysJob([probeVec], null, 0, 2048, scratch, work, slice), work, slice);
    const extViews = dataViewCalls;
    const heads = new Int32Array(2048);
    const matched = run(table.lookupJob(scratch, 2048, heads, work, slice), work, slice).value;
    const lookupViews = dataViewCalls - extViews;
    expect(matched).toBe(2048);
    expect(extViews).toBe(0);
    expect(lookupViews).toBe(0);
  } finally {
    globalThis.DataView = OrigDataView;
    table.close();
    store.close();
    charged.free(KeyScratch.bytes(layout, 2048));
    expect(charged.bytes).toBe(0);
  }
});

it("mixed [65B, NULL, 32B] raw batch reuses at most one DataView across extract and lookup", () => {
  const charged = ledger();
  const layout = new KeyLayout([TEXT], [false]);
  const scratch = new KeyScratch(layout, 2048, charged);
  const slice = new Slice(1000, new TaskClock(() => 0));
  const work = new KeyWork(1 << 20);

  const probeVals: Array<string | null> = [];
  const buildVals: string[] = [];
  for (let i = 0; i < 682; i++) {
    const longKey = `${"L".repeat(61)}${String(i).padStart(4, "0")}`;
    const shortKey = `${"S".repeat(28)}${String(i).padStart(4, "0")}`;
    probeVals.push(longKey, null, shortKey);
    buildVals.push(longKey, shortKey);
  }
  const store = new ColumnStore([TEXT], charged);
  for (const batch of batchesOf(
    [TEXT],
    buildVals.map((k): Row => [k]),
    { batchRows: 2048 },
  ))
    expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
  const table = run(
    JoinTable.buildJob(store, [0], layout, 0, charged, scratch, slice, {}, work),
    work,
    slice,
  ).value;
  if (table === null) throw new Error("table not funded");

  const probeVec = vectorOf(TEXT, probeVals);
  let dataViewCalls = 0;
  const OrigDataView = globalThis.DataView;
  const CountingDataView = new Proxy(OrigDataView, {
    construct(target, args, newTarget) {
      dataViewCalls++;
      return Reflect.construct(target, args, newTarget) as object;
    },
  });
  globalThis.DataView = CountingDataView;
  try {
    run(extractKeysJob([probeVec], null, 0, probeVals.length, scratch, work, slice), work, slice);
    const extViews = dataViewCalls;
    const heads = new Int32Array(probeVals.length);
    const matched = run(
      table.lookupJob(scratch, probeVals.length, heads, work, slice),
      work,
      slice,
    ).value;
    const reusedLookupViews = dataViewCalls - extViews;
    // Also verify standalone lookup (after clearing cached view) allocates at most one DataView.
    scratch.clearRawView();
    const beforeStandalone = dataViewCalls;
    const matched2 = run(
      table.lookupJob(scratch, probeVals.length, heads, work, slice),
      work,
      slice,
    ).value;
    const standaloneLookupViews = dataViewCalls - beforeStandalone;
    expect(matched).toBe(1364);
    expect(matched2).toBe(1364);
    expect(extViews).toBe(1);
    expect(reusedLookupViews).toBe(0);
    expect(standaloneLookupViews).toBe(1);
  } finally {
    globalThis.DataView = OrigDataView;
    table.close();
    store.close();
    charged.free(KeyScratch.bytes(layout, 2048));
    expect(charged.bytes).toBe(0);
  }
});
