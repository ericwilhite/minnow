/**
 * Bounded modify grant spill-batch funding (`plan.ts`, `modify-spool.ts`),
 * stepped batch fallback and deferred batch-0 allocation (`scratch-spill.ts`),
 * and governed OPFS writeback scratch cache (`storage/opfs.ts`).
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { createOpfsBackend, type OpfsDirectoryLike } from "../storage/opfs.js";
import { FileScratch } from "../storage/file-store.js";
import { MemoryFile } from "../storage/memory-store.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { expectBytes } from "../storage/space-test-support.js";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { ReservedGrant } from "../exec/admission.js";
import { ModifySpool, modifySpoolBytes } from "../exec/modify-spool.js";
import { SpillCorruptionError, type SpillPageRef } from "../spill/contract.js";
import { SPILL_BATCH_BYTES, ScratchSpillService } from "../spill/scratch-spill.js";
import type { Operator } from "../exec/pipeline.js";
import type { Batch } from "../vector/vector.js";

const EPOCH = Date.UTC(2026, 0, 1);

const freshMemoryFile = () => new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null });

const makePage = (length: number, seed: number) =>
  Uint8Array.from({ length }, (_, index) => (seed * 31 + index * 7) & 0xff);

function makeBudget(limit: number) {
  const state = {
    used: 0,
    peak: 0,
    allocate(bytes: number) {
      if (state.used + bytes > limit) return false;
      state.used += bytes;
      if (state.used > state.peak) state.peak = state.used;
      return true;
    },
    free(bytes: number) {
      state.used -= bytes;
    },
  };
  return state;
}

function opfsDirectory(disk: SimDisk): OpfsDirectoryLike {
  return {
    async getFileHandle(name: string, options?: { create?: boolean }) {
      if (options?.create !== true && !disk.files.has(name)) {
        const error = new Error(`Not found: ${name}`);
        error.name = "NotFoundError";
        throw error;
      }
      return {
        createSyncAccessHandle: async () => disk.open(name, options?.create === true),
      };
    },
  };
}

function makeWriteBatch(firstKey: number, rowCount: number, generation: number) {
  const keys = new Array<number>(rowCount);
  const numbers = new Array<number>(rowCount);
  const texts = new Array<string>(rowCount);
  const timestamps = new Array<Date>(rowCount);
  for (let i = 0; i < rowCount; i++) {
    const key = firstKey + i;
    keys[i] = key;
    numbers[i] = (key % 4096) + generation * 0.5;
    texts[i] = `g${String(generation)}-row-${String(key)}`;
    timestamps[i] = new Date(EPOCH + (key % 365) * 86_400_000 + generation * 3_600_000);
  }
  return {
    columns: {
      key_id: keys,
      payload_num: numbers,
      payload_text: texts,
      updated_at: timestamps,
    },
  };
}

function openObservedOpfsDb(name: string, memoryLimitBytes?: number) {
  const disk = new SimDisk();
  const counts = new Map<string, number>();
  let recording = false;
  const backend = createOpfsBackend({
    directory: opfsDirectory(disk),
    name,
    locks: new SimLocks(),
    observe: (event) => {
      if (recording) {
        const key = `${event.target}:${event.op}`;
        counts.set(key, (counts.get(key) ?? 0) + 1);
      }
      return () => undefined;
    },
  });
  return {
    disk,
    counts,
    startRecording() {
      counts.clear();
      recording = true;
    },
    stopRecording() {
      recording = false;
    },
    spillCalls(): number {
      let total = 0;
      for (const [key, value] of counts) {
        if (key.startsWith("spill")) total += value;
      }
      return total;
    },
    open() {
      return MinnowDatabase.open({
        backend,
        ...(memoryLimitBytes === undefined ? {} : { memoryLimitBytes }),
      });
    },
  };
}

describe("spill batch funding and bounded OPFS scratch cache", () => {
  it("eliminates OPFS spill syscalls on Update 1/100/10k and Upsert 1/100/10k with exact read-back", async () => {
    for (const kind of ["update", "upsert"] as const) {
      for (const rows of [1, 100, 10_000]) {
        const harness = openObservedOpfsDb(`spill-batch-${kind}-${String(rows)}`);
        const db = await harness.open();
        try {
          await db.execute(
            `CREATE TABLE t (
              key_id DOUBLE PRECISION PRIMARY KEY,
              payload_num DOUBLE PRECISION,
              payload_text TEXT,
              updated_at TIMESTAMP
            )`,
          );
          await db.insert("t", makeWriteBatch(1, rows, 0));

          if (kind === "update") {
            const keys = Array.from({ length: rows }, (_, i) => i + 1);
            const values = keys.map((k) => (k % 4096) + 0.5);
            harness.startRecording();
            await db.update("t", { columns: { key_id: keys, payload_num: values } });
            harness.stopRecording();
          } else {
            const firstKey = Math.floor(rows / 2) + 1;
            const batch = makeWriteBatch(firstKey, rows, 1);
            harness.startRecording();
            await db.upsert("t", batch);
            harness.stopRecording();
          }

          expect(
            harness.spillCalls(),
            `${kind} ${String(rows)} OPFS spill syscalls`,
          ).toBeLessThanOrEqual(5);
          expect(harness.spillCalls()).toBe(0);

          // Exact read-back verification against independent oracle.
          const actual = (
            await db.query(
              "SELECT key_id, payload_num, payload_text, updated_at FROM t ORDER BY key_id",
            )
          ).rows();
          const expectedCount = kind === "update" ? rows : Math.floor(rows / 2) + rows;
          expect(actual).toHaveLength(expectedCount);
          for (let i = 0; i < actual.length; i++) {
            const row = actual[i];
            const key = i + 1;
            const expectedGen = kind === "update" ? 0 : key >= Math.floor(rows / 2) + 1 ? 1 : 0;
            const expectedNum =
              kind === "update" ? (key % 4096) + 0.5 : (key % 4096) + expectedGen * 0.5;
            expect(row?.key_id).toBe(key);
            expect(row?.payload_num).toBe(expectedNum);
            expect(row?.payload_text).toBe(`g${String(expectedGen)}-row-${String(key)}`);
          }
        } finally {
          await db.close();
        }
      }
    }
  }, 60_000);

  it("supports stepped batch fallback (256 KiB -> 64 KiB -> 16 KiB -> unbatched) and deferred batch-0 zero-I/O", async () => {
    let dataWrites = 0;
    let dataReads = 0;
    let metaWrites = 0;
    let metaReads = 0;
    let truncates = 0;
    const rawData = freshMemoryFile();
    const rawMeta = freshMemoryFile();
    const backing = new FileScratch(rawData, () => undefined, rawMeta);
    const rawMetaStore = backing.metadata();
    const countedScratch = {
      metadata: () => ({
        async read(page: number, target: Uint8Array) {
          metaReads++;
          await rawMetaStore.read(page, target);
        },
        async write(page: number, bytes: Uint8Array) {
          metaWrites++;
          await rawMetaStore.write(page, bytes);
        },
        reset: () => rawMetaStore.reset(),
      }),
      async write(offset: number, bytes: Uint8Array) {
        dataWrites++;
        await backing.write(offset, bytes);
      },
      async readInto(offset: number, target: Uint8Array) {
        dataReads++;
        await backing.readInto(offset, target);
      },
      release: (ranges: ReadonlyArray<{ readonly offset: number; readonly length: number }>) =>
        backing.release(ranges),
      async truncate(size: number) {
        truncates++;
        await backing.truncate(size);
      },
    };
    const service = new ScratchSpillService(countedScratch, { budget: makeBudget(Infinity) });

    // Check stepped batch allocation sizes and zero I/O when staying within batch 0.
    const tiers: ReadonlyArray<[limit: number, expectedBatch: number]> = [
      [512 * 1024, SPILL_BATCH_BYTES],
      [100 * 1024, 64 * 1024],
      [32 * 1024, 16 * 1024],
      [8 * 1024, 0],
    ];
    for (const [index, [limit, expectedBatch]] of tiers.entries()) {
      dataWrites = 0;
      dataReads = 0;
      metaWrites = 0;
      metaReads = 0;
      truncates = 0;
      const charge = makeBudget(limit);
      const file = await service.create(index + 1, charge);
      expect(charge.used).toBe(expectedBatch);
      const payload = makePage(4000, index + 1);
      const ref = await file.append(payload);
      expectBytes(await file.read(ref), payload);
      const target = new Uint8Array(ref.length);
      await file.readInto(ref, target);
      expectBytes(target, payload);
      if (expectedBatch > 0) {
        // Deferred batch 0: zero disk or metadata syscalls!
        expect(dataWrites).toBe(0);
        expect(dataReads).toBe(0);
        expect(metaWrites).toBe(0);
        expect(metaReads).toBe(0);
        expect(truncates).toBe(0);
        // Out-of-range ref on deferred batch 0 is rejected as SpillCorruptionError.
        await expect(file.read({ offset: expectedBatch, length: 16, checksum: 0 })).rejects.toThrow(
          SpillCorruptionError,
        );
      } else {
        expect(dataWrites).toBe(1);
        expect(dataReads).toBe(2);
      }
      await file.close();
      expect(charge.used).toBe(0);
      expect(service.bytesInUse).toBe(0);
      if (expectedBatch > 0) {
        expect(metaWrites).toBe(0);
        expect(metaReads).toBe(0);
        expect(truncates).toBe(0);
      }
    }

    // Verify 64 KiB stepped batch flushes in ~64 KiB extents on multi-batch spill (> 256 KiB).
    dataWrites = 0;
    const tightCharge = makeBudget(80 * 1024);
    const multi = await service.create(10, tightCharge);
    expect(tightCharge.used).toBe(64 * 1024);
    const refs: SpillPageRef[] = [];
    for (let i = 0; i < 100; i++) refs.push(await multi.append(makePage(3000, i)));
    // 100 × 3 KB = 300 KB across a 64 KiB batch -> 4 flushed batches (instead of 100 writes!).
    expect(dataWrites).toBeLessThanOrEqual(5);
    for (const [i, ref] of refs.entries()) expectBytes(await multi.read(ref), makePage(3000, i));
    await multi.close();
    expect(tightCharge.used).toBe(0);
    expect(service.bytesInUse).toBe(0);
    await service.close();
  });

  it("translates deferred batch-0 offsets safely when overflowing alongside interleaved files", async () => {
    const rawData = freshMemoryFile();
    const rawMeta = freshMemoryFile();
    const service = new ScratchSpillService(new FileScratch(rawData, () => undefined, rawMeta), {
      budget: makeBudget(Infinity),
    });

    // File B occupies offset 0 on disk first (unbatched).
    const fileB = await service.create(1, makeBudget(0));
    const bPage = makePage(12_000, 99);
    const bRef = await fileB.append(bPage);
    expect(bRef.offset).toBe(0);

    // File A gets a 64 KiB batch and buffers 20 KB in deferred batch 0 (logical offsets [0, 20 KB)).
    const chargeA = makeBudget(80 * 1024);
    const fileA = await service.create(2, chargeA);
    expect(chargeA.used).toBe(64 * 1024);
    const aRefs: Array<[SpillPageRef, Uint8Array]> = [];
    for (let i = 0; i < 4; i++) {
      const bytes = makePage(5000, i);
      aRefs.push([await fileA.append(bytes), bytes]);
    }
    expect(aRefs[0]?.[0].offset).toBe(0);

    // Overflow File A's batch 0 while File B still holds offset 0 -> batch 0 flushes at offset > 0!
    for (let i = 4; i < 20; i++) {
      const bytes = makePage(5000, i);
      aRefs.push([await fileA.append(bytes), bytes]);
    }
    expectBytes(await fileB.read(bRef), bPage);

    // Close File B so offset 0..12 KiB becomes free.
    await fileB.close();

    // Continue appending to File A (crossing multiple batches). Subsequent extents must never
    // alias deferred batch 0's [0, 20 KB) logical offset range.
    for (let i = 20; i < 60; i++) {
      const bytes = makePage(5000, i);
      aRefs.push([await fileA.append(bytes), bytes]);
    }

    for (const [index, [ref, expected]] of aRefs.entries()) {
      expectBytes(await fileA.read(ref), expected, `fileA page ${String(index)}`);
    }
    await fileA.close();
    expect(chargeA.used).toBe(0);
    expect(service.bytesInUse).toBe(0);
    await service.close();
  });

  it("reuses free holes at or above minOffset after deferred batch 0 relocates and preserves state on write failure", async () => {
    const rawDataState = { bytes: new Uint8Array(0), size: 0, holder: null };
    const rawData = new MemoryFile(rawDataState);
    const rawMeta = freshMemoryFile();
    let failNextWrite = false;
    const backing = new FileScratch(rawData, () => undefined, rawMeta);
    const service = new ScratchSpillService(
      {
        metadata: () => backing.metadata(),
        async write(offset: number, bytes: Uint8Array) {
          if (failNextWrite) {
            failNextWrite = false;
            throw new Error("simulated spill write failure");
          }
          await backing.write(offset, bytes);
        },
        readInto: (offset: number, target: Uint8Array) => backing.readInto(offset, target),
        release: (ranges) => backing.release(ranges),
        truncate: (size: number) => backing.truncate(size),
      },
      { budget: makeBudget(Infinity) },
    );

    // 1. Write failure during deferred batch 0 flush must keep buffered pages readable and retryable.
    const chargeFail = makeBudget(80 * 1024);
    const fileFail = await service.create(100, chargeFail);
    const failPages: Array<[SpillPageRef, Uint8Array]> = [];
    for (let i = 0; i < 13; i++) {
      const p = makePage(5000, i);
      failPages.push([await fileFail.append(p), p]);
    }
    // Next append (5 KB -> 70 KB > 64 KiB) triggers deferred batch-0 flush.
    failNextWrite = true;
    const overflowPage = makePage(5000, 13);
    await expect(fileFail.append(overflowPage)).rejects.toThrow("simulated spill write failure");
    // Previously appended pages remain readable directly from the intact deferred batch!
    for (const [ref, expected] of failPages) {
      expectBytes(await fileFail.read(ref), expected);
    }
    // Retrying the append succeeds without leaking or corrupting any page.
    failPages.push([await fileFail.append(overflowPage), overflowPage]);
    for (const [ref, expected] of failPages) {
      expectBytes(await fileFail.read(ref), expected);
    }
    await fileFail.close();
    expect(chargeFail.used).toBe(0);
    expect(service.bytesInUse).toBe(0);

    // 2. Free-list reuse after deferred batch 0 relocates to offset > 0:
    // File B holds offset 0..16 KiB; File A overflows deferred batch 0 (65 KB -> 68 KiB) at 16 KiB;
    // File C allocates 64 KiB above File A and closes, freeing a 64 KiB hole >= minOffset.
    // File A's next extent MUST reuse File C's freed hole rather than growing the file.
    const fileB = await service.create(1, makeBudget(0));
    await fileB.append(makePage(12_000, 1));
    const chargeA = makeBudget(80 * 1024);
    const fileA = await service.create(2, chargeA);
    const aRefs: Array<[SpillPageRef, Uint8Array]> = [];
    for (let i = 0; i < 13; i++) {
      const p = makePage(5000, i);
      aRefs.push([await fileA.append(p), p]);
    }
    // Overflow batch 0 -> lands at offset 12 KiB (rounded to 16 KiB).
    const p13 = makePage(5000, 13);
    aRefs.push([await fileA.append(p13), p13]);

    // File C allocates two unbatched extents after File A, then File D caps the tail so File C's
    // release leaves an interior free hole >= minOffset (rather than truncating the tail).
    const fileC = await service.create(3, makeBudget(0));
    await fileC.append(makePage(64 * 1024, 30));
    const fileD = await service.create(4, makeBudget(0));
    await fileD.append(makePage(8 * 1024, 40));
    const sizeBeforeReuse = rawDataState.size;
    await fileC.close();

    // Appending a 64 KiB page to File A must reuse File C's interior free hole without growing rawData!
    const bigA = makePage(64 * 1024, 50);
    aRefs.push([await fileA.append(bigA), bigA]);
    expect(rawDataState.size).toBe(sizeBeforeReuse);

    for (const [ref, expected] of aRefs) expectBytes(await fileA.read(ref), expected);
    await fileA.close();
    await fileB.close();
    await fileD.close();
    expect(service.bytesInUse).toBe(0);
    await service.close();
  });

  it("funds ModifySpool spill batching under a tight bounded ReservedGrant without unbatched writes", async () => {
    let dataWrites = 0;
    const rawData = freshMemoryFile();
    const rawMeta = freshMemoryFile();
    const backing = new FileScratch(rawData, () => undefined, rawMeta);
    const scratch = {
      metadata: () => backing.metadata(),
      async write(offset: number, bytes: Uint8Array) {
        dataWrites++;
        await backing.write(offset, bytes);
      },
      readInto: (offset: number, target: Uint8Array) => backing.readInto(offset, target),
      release: (ranges: ReadonlyArray<{ readonly offset: number; readonly length: number }>) =>
        backing.release(ranges),
      truncate: (size: number) => backing.truncate(size),
    };
    const service = new ScratchSpillService(scratch, { budget: makeBudget(Infinity) });
    const governor = new Governor(8 * 1024 * 1024);
    const types = [{ kind: "int32", bits: 32 }] as const;
    const minBytes = modifySpoolBytes(types.length);
    const fixed = await governor.admit({
      label: "fixed",
      minimumBytes: minBytes,
      spillable: true,
    });
    const extra = await governor.admit({
      label: "extra",
      minimumBytes: 0,
      spillable: true,
    });
    const lane = await governor.admit({
      label: "progress",
      minimumBytes: 1024 * 1024,
      spillable: true,
    });
    // Bounded grant sized to ONLY modifySpoolBytes (0 spare credit outside Pool): ModifySpool's
    // pool-surplus fallback + stepped batching still batches writes instead of dropping to null!
    const grant = new ReservedGrant(
      fixed,
      extra,
      minBytes,
      new StepLoans(lane, 1024 * 1024, "progress"),
      true,
      () => lane.close(),
      true,
    );
    const controller = new AbortController();
    const spool = new ModifySpool(types, grant, service, 1, controller.signal);
    try {
      const totalRows = 4096;
      const chunk = 64;
      for (let base = 0; base < totalRows; base += chunk) {
        const values = new Int32Array(chunk);
        for (let i = 0; i < chunk; i++) values[i] = base + i;
        const batch: Batch = {
          length: chunk,
          selection: null,
          columns: [
            {
              form: "flat",
              type: types[0],
              length: chunk,
              validity: null,
              data: { layout: "i32", values },
            },
          ],
        };
        spool.push(batch);
        await spool.ready();
      }
      await spool.finish();
      const drained: number[] = [];
      const sink: Operator = {
        push(batch, transfer) {
          const col = batch.columns[0];
          if (col?.form === "flat" && col.data.layout === "i32") {
            for (let i = 0; i < batch.length; i++) drained.push(col.data.values[i] ?? -1);
          }
          transfer?.release();
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      await spool.drain(sink);
      expect(drained).toHaveLength(totalRows);
      expect(drained[0]).toBe(0);
      expect(drained[totalRows - 1]).toBe(totalRows - 1);
      // With stepped batch funding (64 KiB from pool surplus), 4096 i32 rows (~20 KB) stay in
      // deferred batch 0 -> 0 disk writes.
      expect(dataWrites).toBe(0);
    } finally {
      await spool.close();
      grant.close();
      await service.close();
    }
    expect(governor.usedBytes).toBe(0);
  });

  it("keeps single-chunk ModifySpool batches in memory without opening spill files", async () => {
    let creates = 0;
    const base = new ScratchSpillService(
      new FileScratch(freshMemoryFile(), () => undefined, freshMemoryFile()),
      { budget: makeBudget(Infinity) },
    );
    const service = {
      create: (queryId: number, budget: Parameters<typeof base.create>[1]) => {
        creates++;
        return base.create(queryId, budget);
      },
      sweep: () => base.sweep(),
      get bytesInUse() {
        return base.bytesInUse;
      },
    };
    const governor = new Governor(8 * 1024 * 1024);
    const types = [{ kind: "int32", bits: 32 }] as const;
    const grant = await governor.admit({
      label: "modify-small",
      minimumBytes: modifySpoolBytes(types.length),
      spillable: true,
    });
    const controller = new AbortController();
    const spool = new ModifySpool(types, grant, service, 1, controller.signal);
    try {
      let released = 0;
      const values = new Int32Array([10, 20, 30]);
      const state = spool.push(
        {
          length: 3,
          selection: null,
          columns: [
            {
              form: "flat",
              type: types[0],
              length: 3,
              validity: null,
              data: { layout: "i32", values },
            },
          ],
        },
        {
          reclassify: () => 0,
          release: () => {
            released++;
            return 0;
          },
        },
      );
      expect(state).toBe("ready");
      expect(released).toBe(1);
      await spool.finish();
      const drained: number[] = [];
      await spool.drain(
        {
          push(batch, transfer) {
            const col = batch.columns[0];
            if (col?.form === "flat" && col.data.layout === "i32") {
              for (let i = 0; i < batch.length; i++) drained.push(col.data.values[i] ?? -1);
            }
            transfer?.release();
            return "ready";
          },
          ready: () => Promise.resolve(),
          finish: () => undefined,
          abort: () => undefined,
        },
        true,
      );
      expect(drained).toEqual([10, 20, 30]);
      expect(creates).toBe(0);
    } finally {
      await spool.close();
      grant.close();
      await base.close();
    }
    expect(governor.usedBytes).toBe(0);
  });

  it("evicts dirty OPFS scratch cache entries cleanly on multi-MiB spill under tight cap", async () => {
    // 48 MiB cap gives a 4 MiB OPFS scratch cache; upserting ~6 MiB of text forces cache eviction
    // onto the real OPFS `spill` SyncFile and verifies exact read-back + reclamation.
    const harness = openObservedOpfsDb("spill-eviction", 48 * 1024 * 1024);
    const db = await harness.open();
    try {
      await db.execute("CREATE TABLE big (k INTEGER PRIMARY KEY, payload TEXT NOT NULL)");
      const count = 2000;
      const pad = "x".repeat(3000);
      const seedKeys = Array.from({ length: count }, (_, i) => i + 1);
      const seedPayloads = seedKeys.map((k) => `s0-${String(k)}-${pad}`);
      await db.insert("big", { columns: { k: seedKeys, payload: seedPayloads } });

      // Upsert overlapping half + new half with RETURNING so ModifySpool spools ~6 MiB > 4 MiB cache ceiling.
      const firstKey = 1001;
      const upsertKeys = Array.from({ length: count }, (_, i) => firstKey + i);
      const upsertPayloads = upsertKeys.map((k) => `s1-${String(k)}-${pad}`);
      harness.startRecording();
      await db.upsert(
        "big",
        { columns: { k: upsertKeys, payload: upsertPayloads } },
        { returning: ["k"] },
      );
      harness.stopRecording();

      // Cache overflowed and evicted to real OPFS `spill` cleanly, then reclaimed on close.
      expect(harness.counts.get("spill:write") ?? 0).toBeGreaterThan(0);
      expect(harness.disk.files.get("spill")?.current.length ?? 0).toBe(0);

      const verify = (
        await db.query("SELECT COUNT(*) AS n, MIN(k) AS lo, MAX(k) AS hi FROM big")
      ).rows();
      expect(verify).toEqual([{ n: 3000, lo: 1, hi: 3000 }]);

      const sample = (
        await db.query(
          "SELECT k, SUBSTR(payload, 1, 8) AS head FROM big WHERE k IN (1, 1000, 1001, 2000, 3000) ORDER BY k",
        )
      ).rows();
      expect(sample).toEqual([
        { k: 1, head: "s0-1-xxx" },
        { k: 1000, head: "s0-1000-" },
        { k: 1001, head: "s1-1001-" },
        { k: 2000, head: "s1-2000-" },
        { k: 3000, head: "s1-3000-" },
      ]);
    } finally {
      await db.close();
    }
  }, 60_000);

  it("preserves rollback, RETURNING, and Halloween self-update semantics over OPFS", async () => {
    const harness = openObservedOpfsDb("spill-semantics");
    const db = await harness.open();
    try {
      await db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER NOT NULL, tag TEXT NOT NULL)",
      );
      await db.execute("CREATE INDEX idx_items_val ON items (val)");
      const n = 1000;
      await db.insert("items", {
        columns: {
          id: Array.from({ length: n }, (_, i) => i + 1),
          val: Array.from({ length: n }, (_, i) => i + 1),
          tag: Array.from({ length: n }, (_, i) => `t-${String(i + 1)}`),
        },
      });

      // 1. Halloween self-update over indexed column (val = val + 10000): every row updated once.
      harness.startRecording();
      await db.execute("UPDATE items SET val = val + 10000 WHERE val > 0");
      harness.stopRecording();
      expect(harness.spillCalls()).toBe(0);
      const afterHalloween = (
        await db.query("SELECT COUNT(*) AS n, MIN(val) AS lo, MAX(val) AS hi FROM items")
      ).rows();
      expect(afterHalloween).toEqual([{ n, lo: 10001, hi: 11000 }]);

      // 2. UPDATE ... RETURNING over OPFS.
      harness.startRecording();
      const returned = (
        await db.execute("UPDATE items SET tag = 'hot' WHERE id <= 250 RETURNING id, val, tag")
      ).rows();
      harness.stopRecording();
      expect(harness.spillCalls()).toBe(0);
      expect(returned).toHaveLength(250);
      expect(returned.every((row) => row.tag === "hot")).toBe(true);

      // 3. INSERT ... ON CONFLICT DO UPDATE ... RETURNING over OPFS.
      harness.startRecording();
      const upserted = (
        await db.execute(
          `INSERT INTO items (id, val, tag)
           VALUES (1, 99999, 'up'), (2, 99998, 'up'), (1001, 1, 'new')
           ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag
           RETURNING id, val, tag`,
        )
      ).rows();
      harness.stopRecording();
      expect(harness.spillCalls()).toBe(0);
      expect(upserted.sort((a, b) => Number(a.id) - Number(b.id))).toEqual([
        { id: 1, val: 99999, tag: "up" },
        { id: 2, val: 99998, tag: "up" },
        { id: 1001, val: 1, tag: "new" },
      ]);

      // 4. Explicit transaction rollback preserves pre-update state completely.
      await db
        .transaction(async (tx) => {
          await tx.execute("UPDATE items SET val = -1 WHERE id <= 500");
          throw new Error("intentional rollback");
        })
        .catch(() => undefined);
      const afterRollback = (
        await db.query("SELECT COUNT(*) AS neg FROM items WHERE val < 0")
      ).rows();
      expect(afterRollback).toEqual([{ neg: 0 }]);

      // 5. Mid-statement constraint failure rolls back atomically.
      await expect(
        db.execute("UPDATE items SET id = CASE WHEN id = 500 THEN 1 ELSE id END WHERE id <= 500"),
      ).rejects.toThrow();
      const afterFailedUpdate = (
        await db.query(
          "SELECT COUNT(*) AS n, SUM(CASE WHEN id = 1 THEN val ELSE 0 END) AS v1 FROM items",
        )
      ).rows();
      expect(afterFailedUpdate).toEqual([{ n: 1001, v1: 99999 }]);
    } finally {
      await db.close();
    }
  }, 60_000);
});
