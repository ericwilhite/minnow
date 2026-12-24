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
  };
  const append = session.appendLog.bind(session);
  session.appendLog = async (bytes) => {
    if (!store.full) return append(bytes);
    if (store.lands > 0) await append(bytes.slice(0, store.lands));
    throw new StoreQuotaError("no room");
  };
  const truncate = session.truncateLog.bind(session);
  session.truncateLog = async (length) => {
    if (store.cutFails !== null) throw store.cutFails;
    store.cuts.push(length);
    await truncate(length);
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
  return { log, store, stopped, length };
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
  const { log, store, length } = await open(false);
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
  const { log: other, length: expected } = await open(false);
  for (let k = 0; k < 3; k++) await other.append(new Uint8Array(100).fill(k));
  await other.close();
  expect(length()).toBe(expected());
  await log.close();
});

it("says at close that relaxed commits were not stored", async () => {
  const { log, store } = await open(false);
  store.full = true;
  await log.append(new Uint8Array(100));
  await expect.poll(() => log.refused).not.toBeNull();
  expect(await outcome(log.close())).toBeInstanceOf(StoreQuotaError);
});
