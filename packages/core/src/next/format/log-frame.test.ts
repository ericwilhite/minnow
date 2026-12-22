import { describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import {
  FRAME_HEADER_BYTES,
  LogCorruptionError,
  MAX_FRAME_BODY_BYTES,
  MAX_FRAME_BYTES,
  RECOVERY_SCAN_BYTES,
  decodeLogHeader,
  encodeFrame,
  encodeLogHeader,
  frameLength,
  newestLogHeader,
  scanLog,
  scanLogIncremental,
  type LogHeader,
} from "./log-frame.js";

const SALT = 0xabcd_1234;
const unlimited = { allocate: () => true, free: () => undefined };
const INCARNATION = { salt: SALT, firstLsn: 1, rootSequence: 5 };

function body(seed: number, length: number): Uint8Array {
  return Uint8Array.from({ length }, (_, index) => (seed * 31 + index) & 0xff);
}

function concat(parts: readonly Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

/** Frames with chained checksums; `parts` lists each transaction's part count. */
function transactions(parts: readonly number[], salt = SALT, firstLsn = 1, bodyLength = 24) {
  let chain = salt;
  let lsn = firstLsn;
  const frames: Array<{ bytes: Uint8Array; chain: number; lsn: number }> = [];
  for (const count of parts)
    for (let partIndex = 0; partIndex < count; partIndex++) {
      const encoded = encodeFrame(
        { salt, lsn, partIndex, partCount: count },
        body(lsn, bodyLength),
        chain,
      );
      chain = encoded.chain;
      frames.push({ ...encoded, lsn });
      lsn += 1;
    }
  return frames;
}

const header = (fields: Partial<LogHeader>) =>
  encodeLogHeader({
    salt: SALT,
    generation: 1,
    ackEnd: 0,
    ackChain: SALT,
    ackLsn: 0,
    rootSequence: 5,
    ...fields,
  });

const ends = (frames: ReadonlyArray<{ bytes: Uint8Array }>) =>
  frames.reduce<number[]>((acc, frame) => [...acc, (acc.at(-1) ?? 0) + frame.bytes.length], []);

describe("log frame envelope", () => {
  it("pads frames to 8 bytes and scans complete transactions back in order", () => {
    expect([0, 1, 4, 5].map(frameLength)).toEqual([32, 40, 40, 40]);
    const frames = transactions([1, 3, 1]);
    const scan = scanLog(concat(frames.map((f) => f.bytes)), [null, null], INCARNATION);
    expect(scan.frames.map((frame) => [frame.lsn, frame.transaction, frame.partIndex])).toEqual([
      [1, 1, 0],
      [2, 2, 0],
      [3, 2, 1],
      [4, 2, 2],
      [5, 5, 0],
    ]);
    expect(scan.lastLsn).toBe(5);
    expect(scan.chain).toBe(frames[4]?.chain);
    expect(scan.validEnd).toBe(ends(frames).at(-1));
  });

  it("stops at the first damaged frame of an unacknowledged tail", () => {
    const frames = transactions([1, 1, 1], SALT, 1, 40);
    const bytes = concat(frames.map((f) => f.bytes));
    const [first = 0, second = 0] = ends(frames);
    for (let byte = first; byte < second; byte++) {
      const damaged = bytes.slice();
      damaged[byte] = (damaged[byte] ?? 0) ^ 1;
      const scan = scanLog(damaged, [null, null], INCARNATION);
      expect(scan.frames.length, `byte ${String(byte)}`).toBe(1);
      expect(scan.validEnd).toBe(first);
    }
  });

  it("does not revive a stale frame behind a rewritten one (chained checksums)", () => {
    const [a, b] = transactions([1, 1]);
    const c = encodeFrame({ salt: SALT, lsn: 1, partIndex: 0, partCount: 1 }, body(99, 24), SALT);
    expect(a?.bytes.length).toBe(c.bytes.length);
    const scan = scanLog(
      concat([c.bytes, b?.bytes ?? new Uint8Array()]),
      [null, null],
      INCARNATION,
    );
    expect(scan.frames.length).toBe(1);
  });

  it("ignores frames of another incarnation and requires contiguous LSNs from the root", () => {
    const foreign = transactions([1], 77);
    expect(
      scanLog(foreign[0]?.bytes ?? new Uint8Array(), [null, null], INCARNATION).frames,
    ).toEqual([]);
    const fromFive = transactions([1], SALT, 5);
    const bytes = fromFive[0]?.bytes ?? new Uint8Array();
    expect(scanLog(bytes, [null, null], INCARNATION).frames).toEqual([]);
    expect(scanLog(bytes, [null, null], { ...INCARNATION, firstLsn: 5 }).frames.length).toBe(1);
  });
});

describe("multipart transactions", () => {
  it("drops an incomplete transaction and exposes the last complete boundary (review probe)", () => {
    const frames = transactions([1, 3]);
    const [firstEnd] = ends(frames);
    const scan = scanLog(concat(frames.slice(0, 3).map((f) => f.bytes)), [null, null], INCARNATION);
    expect(scan.frames.length).toBe(1);
    expect(scan.validEnd).toBe(firstEnd);
    expect(scan.lastLsn).toBe(1);
    expect(scan.abandonedParts).toBe(2);
    const lone = transactions([2]);
    expect(scanLog(lone[0]?.bytes ?? new Uint8Array(), [null, null], INCARNATION).validEnd).toBe(0);
  });

  it("an unrelated transaction cannot complete an abandoned prefix", () => {
    const [part0] = transactions([2]);
    const independent = encodeFrame(
      { salt: SALT, lsn: 2, partIndex: 0, partCount: 1 },
      body(7, 24),
      part0?.chain ?? 0,
    );
    const wrongCount = encodeFrame(
      { salt: SALT, lsn: 2, partIndex: 1, partCount: 3 },
      body(8, 24),
      part0?.chain ?? 0,
    );
    for (const next of [independent, wrongCount]) {
      const bytes = concat([part0?.bytes ?? new Uint8Array(), next.bytes]);
      const scan = scanLog(bytes, [null, null], INCARNATION);
      expect(scan.frames).toEqual([]);
      expect(scan.validEnd).toBe(0);
    }
  });
});

describe("log header slots and the acknowledged boundary", () => {
  it("round-trips a header and refuses a torn or unsafe one", () => {
    const fields = {
      salt: SALT,
      generation: 2 ** 40,
      ackEnd: 2 ** 33,
      ackChain: 5,
      ackLsn: 9,
      rootSequence: 2 ** 52,
    };
    const bytes = encodeLogHeader(fields);
    expect(decodeLogHeader(bytes)).toEqual(fields);
    for (let cut = 0; cut < bytes.length; cut++)
      expect(decodeLogHeader(bytes.slice(0, cut))).toBeNull();
    const flipped = bytes.slice();
    flipped[21] = (flipped[21] ?? 0) ^ 4;
    expect(decodeLogHeader(flipped)).toBeNull();
    expect(() => encodeLogHeader({ ...fields, ackEnd: 2 ** 53 })).toThrow(RangeError);
  });

  it("takes the newest valid slot of this salt", () => {
    const older = header({ generation: 1 });
    const newer = header({ generation: 2 });
    const foreign = encodeLogHeader({
      salt: 1,
      generation: 9,
      ackEnd: 0,
      ackChain: 1,
      ackLsn: 0,
      rootSequence: 1,
    });
    expect(newestLogHeader([older, newer], SALT)).toMatchObject({
      header: { generation: 2 },
      nextSlot: 0,
    });
    expect(newestLogHeader([newer, older], SALT)).toMatchObject({
      header: { generation: 2 },
      nextSlot: 1,
    });
    expect(newestLogHeader([foreign, older], SALT).header?.generation).toBe(1);
    expect(newestLogHeader([newer.slice(0, 20), older], SALT).header?.generation).toBe(1);
  });

  it("refuses to lose an acknowledged frame, and accepts losing the unacknowledged tail", () => {
    const frames = transactions([1, 1, 1], SALT, 1, 30);
    const bytes = concat(frames.map((f) => f.bytes));
    const [firstEnd = 0, secondEnd = 0] = ends(frames);
    const ack = header({ ackEnd: secondEnd, ackChain: frames[1]?.chain ?? 0, ackLsn: 2 });
    expect(scanLog(bytes.slice(0, secondEnd + 8), [ack, null], INCARNATION).frames.length).toBe(2);
    expect(() => scanLog(bytes.slice(0, firstEnd + 8), [ack, null], INCARNATION)).toThrow(
      LogCorruptionError,
    );
  });

  it("validates the whole boundary tuple (review probes: interior ack, wrong ack LSN, empty)", () => {
    const frames = transactions([1, 3]);
    const bytes = concat(frames.map((f) => f.bytes));
    const [firstEnd = 0, secondEnd = 0] = ends(frames);
    const chain0 = frames[0]?.chain ?? 0;
    const cases = [
      ["wrong chain", header({ ackEnd: firstEnd, ackChain: 1, ackLsn: 1 })],
      ["wrong LSN", header({ ackEnd: firstEnd, ackChain: chain0, ackLsn: 999 })],
      ["interior of a frame", header({ ackEnd: 8, ackChain: chain0, ackLsn: 1 })],
      [
        "inside a transaction",
        header({ ackEnd: secondEnd, ackChain: frames[1]?.chain ?? 0, ackLsn: 2 }),
      ],
      ["empty with the wrong chain", header({ ackEnd: 0, ackChain: 3, ackLsn: 0 })],
      ["empty with the wrong LSN", header({ ackEnd: 0, ackChain: SALT, ackLsn: 4 })],
    ] as const;
    for (const [label, slot] of cases)
      expect(() => scanLog(bytes, [slot, null], INCARNATION), label).toThrow(LogCorruptionError);
    const good = header({ ackEnd: firstEnd, ackChain: chain0, ackLsn: 1 });
    expect(scanLog(bytes, [good, null], INCARNATION).frames.length).toBe(4);
  });

  it("detects a root that was rolled back behind its log (lying flush)", () => {
    const incarnation = (rootSequence: number) =>
      encodeLogHeader({
        salt: 0x5555,
        generation: 1,
        ackEnd: 0,
        ackChain: 0x5555,
        ackLsn: 0,
        rootSequence,
      });
    expect(() => scanLog(new Uint8Array(0), [incarnation(6), null], INCARNATION)).toThrow(
      LogCorruptionError,
    );
    expect(scanLog(new Uint8Array(0), [incarnation(4), null], INCARNATION).frames).toEqual([]);
  });
});

describe("incremental recovery scan (review A1-2 finding 10)", () => {
  it("scans a log far larger than its memory cap, one window at a time, with the same result", async () => {
    // The scan's memory is its admitted `RECOVERY_SCAN_BYTES`: one window, never the whole log.
    const CAP = RECOVERY_SCAN_BYTES;
    // ~2.4 MB of log: 300 transactions of 1–3 parts, 8 KiB bodies, then an abandoned tail part.
    const counts = Array.from({ length: 300 }, (_, i) => 1 + (i % 3));
    const frames = transactions([...counts, 2], SALT, 1, 8 * 1024);
    const bytes = concat(frames.slice(0, -1).map((f) => f.bytes));
    expect(bytes.length).toBeGreaterThan(2 * CAP);
    let largestRead = 0;
    let totalRead = 0;
    const reader = {
      length: bytes.length,
      read: async (offset: number, length: number) => {
        largestRead = Math.max(largestRead, length);
        totalRead += length;
        return bytes.slice(offset, offset + length);
      },
    };
    const committed: Array<{ transaction: number; lsns: number[]; checksum: number }> = [];
    let staged: Array<{ lsn: number; body: Uint8Array }> = [];
    let abandoned = 0;
    const summary = await scanLogIncremental(
      reader,
      [null, null],
      INCARNATION,
      {
        part(frame) {
          staged.push({ lsn: frame.lsn, body: frame.body.slice() });
        },
        commit(transaction) {
          committed.push({
            transaction,
            lsns: staged.map((part) => part.lsn),
            checksum: staged.reduce(
              (sum, part) => (sum + (part.body[0] ?? 0) + part.body.length) | 0,
              0,
            ),
          });
          staged = [];
        },
        abandon(parts) {
          abandoned = parts;
          staged = [];
        },
      },
      unlimited,
    );
    const whole = scanLog(bytes, [null, null], INCARNATION);
    expect(largestRead).toBeLessThanOrEqual(CAP);
    expect(totalRead).toBeLessThan(bytes.length + 64 * frames.length);
    expect(committed.length).toBe(300);
    expect(committed.flatMap((t) => t.lsns)).toEqual(whole.frames.map((f) => f.lsn));
    expect(abandoned).toBe(1);
    expect(summary).toEqual({
      validEnd: whole.validEnd,
      chain: whole.chain,
      lastLsn: whole.lastLsn,
      abandonedParts: whole.abandonedParts,
      header: whole.header,
    });
  });

  it("enforces the same boundary rules as the in-memory scan", async () => {
    const frames = transactions([1, 1]);
    const bytes = concat(frames.map((f) => f.bytes));
    const reader = {
      length: bytes.length,
      read: async (o: number, l: number) => bytes.slice(o, o + l),
    };
    const sink = { part: () => undefined, commit: () => undefined, abandon: () => undefined };
    const missing = header({ ackEnd: bytes.length + 40, ackChain: 1, ackLsn: 3 });
    await expect(
      scanLogIncremental(reader, [missing, null], INCARNATION, sink, unlimited),
    ).rejects.toThrow(LogCorruptionError);
  });
});

describe("windowed recovery reads", () => {
  const sink = () => {
    const seen: number[] = [];
    let staged: number[] = [];
    let abandoned = 0;
    return {
      seen,
      get abandoned() {
        return abandoned;
      },
      part(frame: { lsn: number }) {
        staged.push(frame.lsn);
      },
      commit() {
        seen.push(...staged);
        staged = [];
      },
      abandon(parts: number) {
        abandoned = parts;
        staged = [];
      },
    };
  };

  it("reads a log of small frames a window at a time, not twice per frame", async () => {
    // ~8 MiB of 64-byte-body frames: the per-frame scan made two reads (two IndexedDB
    // transactions) for each of ~90,000 frames.
    const frames = transactions(Array<number>(90_000).fill(1), SALT, 1, 64);
    const bytes = concat(frames.map((f) => f.bytes));
    let reads = 0;
    const reader = {
      length: bytes.length,
      read: async (offset: number, length: number) => {
        reads++;
        return bytes.slice(offset, offset + length);
      },
    };
    const collected = sink();
    const summary = await scanLogIncremental(
      reader,
      [null, null],
      INCARNATION,
      collected,
      unlimited,
    );
    expect(collected.seen.length).toBe(90_000);
    expect(summary.validEnd).toBe(bytes.length);
    expect(reads).toBeLessThanOrEqual(Math.ceil(bytes.length / MAX_FRAME_BYTES) + 1);
  });

  it.each(seedsFor("next-log-window", [0x10f, 77, 4242]))(
    "matches the in-memory scan across window edges, torn tails and damage (seed %i)",
    async (seed) => {
      const random = mulberry32(seed);
      for (let round = 0; round < 6; round++) {
        // Bodies up to the largest frame, so frames straddle window edges in every position.
        const counts = Array.from({ length: 6 + Math.floor(random() * 10) }, () =>
          random() < 0.3 ? 2 + Math.floor(random() * 2) : 1,
        );
        let chain = SALT;
        let lsn = 1;
        const parts: Uint8Array[] = [];
        for (const count of counts)
          for (let partIndex = 0; partIndex < count; partIndex++) {
            const size = random() < 0.2 ? MAX_FRAME_BODY_BYTES : Math.floor(random() * 300_000) + 1;
            const encoded = encodeFrame(
              { salt: SALT, lsn, partIndex, partCount: count },
              body(lsn, size),
              chain,
            );
            chain = encoded.chain;
            parts.push(encoded.bytes);
            lsn++;
          }
        let bytes = concat(parts);
        const damage = random();
        if (damage < 0.35) bytes = bytes.slice(0, Math.floor(random() * bytes.length));
        else if (damage < 0.7) {
          const at = Math.floor(random() * bytes.length);
          bytes[at] = (bytes[at] ?? 0) ^ 0x5a;
        }
        const whole = scanLog(bytes, [null, null], INCARNATION);
        let largest = 0;
        const reader = {
          length: bytes.length,
          read: async (offset: number, length: number) => {
            if (offset < 0 || offset + length > bytes.length) throw new RangeError("past the end");
            largest = Math.max(largest, length);
            return bytes.slice(offset, offset + length);
          },
        };
        const collected = sink();
        const summary = await scanLogIncremental(
          reader,
          [null, null],
          INCARNATION,
          collected,
          unlimited,
        );
        expect(largest).toBeLessThanOrEqual(RECOVERY_SCAN_BYTES);
        expect(collected.seen).toEqual(whole.frames.map((frame) => frame.lsn));
        expect(collected.abandoned).toBe(whole.abandonedParts);
        expect(summary).toEqual({
          validEnd: whole.validEnd,
          chain: whole.chain,
          lastLsn: whole.lastLsn,
          abandonedParts: whole.abandonedParts,
          header: whole.header,
        });
      }
    },
  );

  it("falls back to exact per-frame reads when a window read fails past the valid frames", async () => {
    const frames = transactions([1, 1, 1], SALT, 1, 4096);
    const valid = concat(frames.map((f) => f.bytes));
    // A reader that cannot serve the torn bytes after the valid frames: a window covering them
    // fails, while the frame-by-frame reads never touch them.
    const bytes = concat([valid, new Uint8Array(8192)]);
    const reader = {
      length: bytes.length,
      read: async (offset: number, length: number) => {
        if (offset + length > valid.length + FRAME_HEADER_BYTES)
          throw new Error("unreadable torn tail");
        return bytes.slice(offset, offset + length);
      },
    };
    const collected = sink();
    const summary = await scanLogIncremental(
      reader,
      [null, null],
      INCARNATION,
      collected,
      unlimited,
    );
    expect(collected.seen).toEqual([1, 2, 3]);
    expect(summary.validEnd).toBe(valid.length);
    // A failing exact read still fails the scan exactly as before.
    const broken = {
      length: bytes.length,
      read: async () => {
        throw new Error("log unreadable");
      },
    };
    await expect(
      scanLogIncremental(broken, [null, null], INCARNATION, sink(), unlimited),
    ).rejects.toThrow("log unreadable");
  });
});

describe("recovery memory (review A1-3 finding 7)", () => {
  const MiB = 1024 * 1024;
  const reader = (bytes: Uint8Array, reads: number[] = []) => ({
    length: bytes.length,
    read: async (offset: number, length: number) => {
      reads.push(length);
      return bytes.slice(offset, offset + length);
    },
  });

  it("caps frames at 1 MiB, so large commits go multipart", () => {
    expect(frameLength(MAX_FRAME_BODY_BYTES)).toBe(MAX_FRAME_BYTES);
    expect(() =>
      encodeFrame(
        { salt: SALT, lsn: 1, partIndex: 0, partCount: 1 },
        new Uint8Array(MAX_FRAME_BODY_BYTES + 1),
        SALT,
      ),
    ).toThrow(RangeError);
  });

  it("scans maximum-size frames inside its admitted minimum under a real Governor", async () => {
    const governor = new Governor(16 * MiB);
    const grant = await governor.admit({
      label: "recovery",
      minimumBytes: RECOVERY_SCAN_BYTES,
      spillable: false,
    });
    const frames = transactions([1, 3], SALT, 1, MAX_FRAME_BODY_BYTES);
    const bytes = concat(frames.map((f) => f.bytes));
    const reads: number[] = [];
    let peak = 0;
    let committed = 0;
    const summary = await scanLogIncremental(
      reader(bytes, reads),
      [null, null],
      INCARNATION,
      {
        part() {
          peak = Math.max(peak, grant.allocated);
        },
        commit() {
          committed += 1;
        },
        abandon: () => undefined,
      },
      grant,
    );
    expect(committed).toBe(2);
    expect(summary.validEnd).toBe(4 * MAX_FRAME_BYTES);
    // One window, never more than the admitted minimum, always holding a whole frame.
    expect(Math.max(...reads)).toBe(RECOVERY_SCAN_BYTES);
    expect(peak).toBe(RECOVERY_SCAN_BYTES);
    expect(grant.allocated).toBe(0);
    expect(governor.peakBytes).toBeLessThanOrEqual(governor.capBytes);
    grant.close();
  });

  it("refuses to start without its minimum, before reading anything", async () => {
    const governor = new Governor(16 * MiB);
    const small = await governor.admit({ label: "small", minimumBytes: 4096, spillable: false });
    const reads: number[] = [];
    await expect(
      scanLogIncremental(
        reader(new Uint8Array(64), reads),
        [null, null],
        INCARNATION,
        { part: () => undefined, commit: () => undefined, abandon: () => undefined },
        small,
      ),
    ).rejects.toThrow(RangeError);
    expect(reads).toEqual([]);
    small.close();
  });

  it("abandons staged parts and frees its memory when the sink or validation fails", async () => {
    const governor = new Governor(16 * MiB);
    const grant = await governor.admit({
      label: "recovery",
      minimumBytes: RECOVERY_SCAN_BYTES,
      spillable: false,
    });
    const frames = transactions([1, 3], SALT, 1, 64);
    const bytes = concat(frames.map((f) => f.bytes));
    const abandoned: number[] = [];
    const failing = {
      part: () => undefined,
      commit(transaction: number) {
        if (transaction === 2) throw new Error("sink failed");
      },
      abandon(parts: number) {
        abandoned.push(parts);
      },
    };
    await expect(
      scanLogIncremental(reader(bytes), [null, null], INCARNATION, failing, grant),
    ).rejects.toThrow("sink failed");
    expect(abandoned).toEqual([3]);
    expect(grant.allocated).toBe(0);
    // Validation fails after parts of an incomplete transaction were delivered: same cleanup.
    abandoned.length = 0;
    const [firstEnd = 0] = ends(frames);
    const ack = header({ ackEnd: bytes.length + 8, ackChain: 1, ackLsn: 9 });
    const partial = bytes.slice(0, firstEnd + 2 * (frames[1]?.bytes.length ?? 0));
    await expect(
      scanLogIncremental(
        reader(partial),
        [ack, null],
        INCARNATION,
        { ...failing, commit: () => undefined },
        grant,
      ),
    ).rejects.toThrow(LogCorruptionError);
    expect(abandoned).toEqual([2]);
    expect(grant.allocated).toBe(0);
    grant.close();
    expect(governor.usedBytes).toBe(0);
  });
});
