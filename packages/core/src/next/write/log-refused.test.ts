/**
 * A log write the browser refuses space for (write/log.ts "Refused space").
 *
 * Law (access/write-path.ts "Full storage"): `StoreQuotaError` says the commit was not stored, so
 * it is given only once the refused bytes are durably gone; when they cannot be removed the
 * outcome is unknown, and the error says that instead. A relaxed commit was acknowledged already:
 * its frame is kept, and written again in its place when there is room.
 */
import { expect, it } from "vitest";
import { WritePathFailedError } from "../access/write-path.js";
import { StoreQuotaError, type StoreSession } from "../storage/contract.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { decodeLogHeader, MAX_FRAME_BODY_BYTES } from "../format/log-frame.js";
import { LogAppender } from "./log.js";

async function open(strict: boolean) {
  const backend = new MemoryBackend();
  const lease = await backend.acquire();
  const session: StoreSession = await backend.open(lease);
  const store = {
    session,
    /** Bytes of a refused append that still land. */
    lands: 0,
    full: false,
    cutFails: null as Error | null,
    cuts: [] as number[],
    /** Holds a cut back until it settles. */
    cutting: null as Promise<void> | null,
    /** The LSN each header written so far acknowledges. */
    acked: [] as number[],
  };
  const append = session.appendLog.bind(session);
  session.appendLog = async (bytes) => {
    if (!store.full) return append(bytes);
    if (store.lands > 0) await append(bytes.slice(0, store.lands));
    throw new StoreQuotaError("no room");
  };
  const truncate = session.truncateLog.bind(session);
  session.truncateLog = async (length) => {
    if (store.cutting !== null) await store.cutting;
    if (store.cutFails !== null) throw store.cutFails;
    store.cuts.push(length);
    await truncate(length);
  };
  const header = session.writeLogHeader.bind(session);
  session.writeLogHeader = async (slot, bytes) => {
    store.acked.push(decodeLogHeader(bytes)?.ackLsn ?? -1);
    await header(slot, bytes);
  };
  const stopped: Error[] = [];
  const log = new LogAppender(
    session,
    {
      salt: 1,
      chain: 1,
      end: 0,
      lastLsn: 0,
      generation: 0,
      nextSlot: 0,
      acked: { end: 0, chain: 1, lsn: 0 },
      rootSequence: 1,
    },
    strict,
    (error) => stopped.push(error),
  );
  const length = () => session.logLength();
  return { log, store, stopped, length, session };
}

const outcome = (work: Promise<unknown> | null) =>
  (work ?? Promise.resolve()).then(
    () => null,
    (error: unknown) => error,
  );

it("cuts a partly written group off before it says the commit was not stored", async () => {
  const { log, store, stopped, length } = await open(true);
  await log.durable(await log.append(new Uint8Array(100)));
  const kept = length();
  store.full = true;
  store.lands = 60;
  const lsn = await log.append(new Uint8Array(100));
  let lengthAtRefusal = -1;
  const error = await outcome(
    log.durable(lsn)?.finally(() => {
      lengthAtRefusal = length();
    }) ?? null,
  );
  expect(error).toBeInstanceOf(StoreQuotaError);
  expect(lengthAtRefusal).toBe(kept);
  expect(log.failure).toBeNull();
  expect(stopped).toEqual([log.refused]);
  // Nothing more is taken, and asking again later answers the same.
  expect(() => log.append(new Uint8Array(1))).toThrow(StoreQuotaError);
  expect(await outcome(log.durable(lsn))).toBeInstanceOf(StoreQuotaError);
  store.full = false;
  await log.recover();
  await log.close();
  expect(length(), "a refused strict commit is never written later").toBe(kept);
});

it("reports an unknown outcome when the refused bytes cannot be removed", async () => {
  const { log, store } = await open(true);
  store.full = true;
  store.lands = 60;
  store.cutFails = new Error("the disk is gone");
  const error = await outcome(log.durable(await log.append(new Uint8Array(100))));
  expect(error).toBeInstanceOf(WritePathFailedError);
  expect(log.failure).toBe(error);
});

it("keeps relaxed commits and writes them, in order, once there is room", async () => {
  const { log, store, length, session } = await open(false);
  store.full = true;
  store.lands = 10;
  for (let k = 0; k < 3; k++) await log.append(new Uint8Array(100).fill(k));
  await expect.poll(() => log.refused).not.toBeNull();
  expect(log.unsaved).toBe(true);
  expect(await outcome(log.recover())).toBeInstanceOf(StoreQuotaError);
  expect(log.failure).toBeNull();
  store.full = false;
  await log.recover();
  expect(log.unsaved).toBe(false);
  // As the same commits are stored without a refusal, byte for byte: a replay chains the frames.
  const { log: other, session: expected } = await open(false);
  for (let k = 0; k < 3; k++) await other.append(new Uint8Array(100).fill(k));
  await other.flush();
  expect(await session.readLog(0, length())).toEqual(
    await expected.readLog(0, expected.logLength()),
  );
  await other.close();
  await log.close();
});

it("writes a commit acknowledged while the refused group was being written after that group", async () => {
  const { log, session } = await open(false);
  const append = session.appendLog.bind(session);
  // The refusal comes while a second group is already queued behind the first.
  let refuse!: () => void;
  const written = new Promise<void>((resolve) => {
    session.appendLog = async () => {
      resolve();
      await new Promise<void>((held) => (refuse = held));
      throw new StoreQuotaError("no room");
    };
  });
  for (let k = 0; k < 2; k++) await log.append(new Uint8Array(100).fill(k));
  await written;
  for (let k = 2; k < 4; k++) await log.append(new Uint8Array(100).fill(k));
  refuse();
  await expect.poll(() => log.refused).not.toBeNull();
  session.appendLog = append;
  await log.recover();
  const { log: other, session: expected } = await open(false);
  for (let k = 0; k < 4; k++) await other.append(new Uint8Array(100).fill(k));
  await other.flush();
  expect(await session.readLog(0, session.logLength())).toEqual(
    await expected.readLog(0, expected.logLength()),
  );
  await other.close();
  await log.close();
});

it.each([true, false])(
  "cuts a log that a recycle started anew at its own end (strict: %s)",
  async (strict) => {
    const { log, store, session, length } = await open(strict);
    await log.durable(await log.append(new Uint8Array(300)));
    const cut = log.beginRecycle();
    await log.flushEncoded();
    await session.resetLog();
    await log.finishRecycle({ salt: 2, firstLsn: cut + 1, rootSequence: 2 });
    // The first commit of the new log is refused: its end is 0, not where the old log ended.
    store.full = true;
    store.lands = 60;
    const lsn = await log.append(new Uint8Array(100));
    expect(await outcome(log.durable(lsn))).toBeInstanceOf(StoreQuotaError);
    expect(log.failure).toBeNull();
    expect([...new Set(store.cuts)]).toEqual([0]);
    expect(length()).toBe(0);
    store.full = false;
    await log.recover();
    expect(log.unsaved).toBe(false);
    await log.close();
  },
);

it("says at close that relaxed commits were not stored", async () => {
  const { log, store } = await open(false);
  store.full = true;
  await log.append(new Uint8Array(100));
  await expect.poll(() => log.refused).not.toBeNull();
  expect(await outcome(log.close())).toBeInstanceOf(StoreQuotaError);
});

it("does not count a cut that was itself refused space as one that removed the bytes", async () => {
  const { log, store } = await open(true);
  store.full = true;
  store.lands = 60;
  store.cutFails = new StoreQuotaError("no room to cut either");
  const error = await outcome(log.durable(await log.append(new Uint8Array(100))));
  expect(error).toBeInstanceOf(WritePathFailedError);
  expect(log.failure).toBe(error);
});

it("tells nobody that a commit was not stored before the cut is done", async () => {
  const { log, store } = await open(true);
  let cut!: () => void;
  store.cutting = new Promise((resolve) => (cut = resolve));
  store.full = true;
  store.lands = 60;
  const lsn = await log.append(new Uint8Array(100));
  await expect.poll(() => log.refused).not.toBeNull();
  let told = 0;
  // One asked before the refusal would do the same; this one asks while the cut still runs.
  const late = outcome(log.durable(lsn)).finally(() => told++);
  await new Promise((resolve) => setTimeout(resolve, 5));
  expect(told).toBe(0);
  store.cutFails = new Error("the disk is gone");
  cut();
  expect(await late, "the cut failed: unknown").toBeInstanceOf(WritePathFailedError);
});

it("keeps a relaxed commit of many frames whole, though memory holds only the last", async () => {
  const parts = 3;
  const run = async (refuse: boolean) => {
    const { log, store, session } = await open(false);
    await log.append(new Uint8Array(50).fill(9));
    await log.flush();
    await log.appendStream((parts - 1) * MAX_FRAME_BODY_BYTES + 100, (body, offset) => {
      body.fill(1 + offset / MAX_FRAME_BODY_BYTES);
    });
    store.full = refuse; // Acknowledged now; only its last frame is still to be written.
    if (refuse) {
      await expect.poll(() => log.refused).not.toBeNull();
      store.full = false;
      await log.recover();
    } else await log.flush();
    const bytes = await session.readLog(0, session.logLength());
    await log.close();
    return bytes;
  };
  const [whole, recovered] = [await run(false), await run(true)];
  expect(recovered.length).toBe(whole.length);
  expect(Buffer.compare(recovered, whole)).toBe(0);
});

it("acknowledges recovered commits in a header only after their own flush", async () => {
  const { log, store } = await open(false);
  const first = await log.append(new Uint8Array(100));
  await log.flush();
  store.full = true;
  const last = await log.append(new Uint8Array(100));
  await expect.poll(() => log.refused).not.toBeNull();
  store.full = false;
  store.acked.length = 0;
  await log.recover();
  // Were the power lost between them, a header ahead of the frames would call their loss damage.
  expect(store.acked).toEqual([first]);
  expect(log.durableLsn).toBe(last);
  await log.close();
});

it("lets the receipt of a relaxed commit wait for room, and reject only once it is lost", async () => {
  for (const lost of [false, true]) {
    const { log, store } = await open(false);
    store.full = true;
    const lsn = await log.append(new Uint8Array(100));
    let result: unknown = "waiting";
    const receipt = outcome(log.stored(lsn)).then((error) => (result = error));
    await expect.poll(() => log.refused).not.toBeNull();
    await outcome(log.recover());
    const second = outcome(log.stored(lsn)); // Asked for after the refusal: the same.
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(result, "a refusal says nothing about it yet").toBe("waiting");
    if (!lost) {
      store.full = false;
      await log.recover();
      await receipt;
      expect([result, await second]).toEqual([null, null]);
      await log.close();
      continue;
    }
    expect(await outcome(log.close())).toBeInstanceOf(StoreQuotaError);
    await receipt;
    expect(result).toBeInstanceOf(StoreQuotaError);
    expect(await second).toBeInstanceOf(StoreQuotaError);
  }
});

it("starts the new log again when its reset is refused a second time, as the first question for room meets it", async () => {
  const { log, session } = await open(false);
  await log.durable(await log.append(new Uint8Array(300)));
  await log.flush();
  const cut = log.beginRecycle();
  await log.flushEncoded();
  // Acknowledged while the root was published: it has only the new log to go to.
  await log.append(new Uint8Array(100).fill(7));
  log.refuseRecycle(
    { salt: 2, firstLsn: cut + 1, rootSequence: 2 },
    new StoreQuotaError("no room"),
  );
  const reset = session.resetLog.bind(session);
  let resets = 0;
  session.resetLog = async () => {
    if (resets++ === 0) throw new StoreQuotaError("no room");
    await reset();
  };
  expect(await outcome(log.recover())).toBeInstanceOf(StoreQuotaError);
  expect(log.unsaved, "it is still owed").toBe(true);
  await log.recover();
  expect(log.unsaved).toBe(false);
  // Nothing of the old log is left for a reopen to read: neither its frames nor its headers.
  const headers = (await session.readLogHeaders()).map((bytes) => decodeLogHeader(bytes));
  for (const header of headers) if (header !== null) expect(header.salt).toBe(2);
  expect(resets).toBe(2);
  await log.close();
});
