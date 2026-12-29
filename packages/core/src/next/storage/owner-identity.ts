/** Durable, monotonic native ownership identity. No capability proof can retarget a newer lock. */
import {
  DURABLE_FORMATS,
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
  DurableFormatError,
  requireHeader,
} from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { OwnershipLostError, StoreCorruptionError, StoreLockedError } from "./contract.js";

export interface OwnerIdentity {
  readonly epoch: number;
  readonly generation: number;
  readonly reader: number;
  readonly writer: number;
}
export const EMPTY_IDENTITY: OwnerIdentity = Object.freeze({
  epoch: 0,
  generation: 0,
  reader: 0,
  writer: 0,
});
export const OWNER_IDENTITY_BYTES = 40;
const OWNER_MAGIC = DURABLE_FORMATS.epochSlot.magic;
export function sameIdentity(a: OwnerIdentity, b: OwnerIdentity): boolean {
  return (
    a.epoch === b.epoch &&
    a.generation === b.generation &&
    a.reader === b.reader &&
    a.writer === b.writer
  );
}
export function requireIdentity(actual: OwnerIdentity, expected: OwnerIdentity): void {
  if (!sameIdentity(actual, expected)) throw new OwnershipLostError(expected.epoch);
}
export function nextIdentity(previous: OwnerIdentity, takeover: boolean): OwnerIdentity {
  const epoch = previous.epoch + (takeover ? 1 : 0),
    generation = previous.generation + 1;
  if (!Number.isSafeInteger(epoch) || !Number.isSafeInteger(generation) || epoch < 1)
    throw new StoreCorruptionError("The native owner identity is exhausted");
  return { epoch, generation, reader: DURABLE_READER_VERSION, writer: DURABLE_WRITER_VERSION };
}
/**
 * The oldest fence capabilities this build opens. 1.0 has no released predecessor, so the
 * supported range is exactly the current version. A later build that upgrades older stores on
 * open lowers these to the oldest version it upgrades (and widens the `epochSlot` registry).
 */
export const OLDEST_SUPPORTED_READER_VERSION = DURABLE_READER_VERSION;
export const OLDEST_SUPPORTED_WRITER_VERSION = DURABLE_WRITER_VERSION;
/** Whether a record needing `reader` and `writer` is from before the oldest version this build opens. */
export function predatesSupport(reader: number, writer: number): boolean {
  return (
    reader <= DURABLE_READER_VERSION &&
    writer <= DURABLE_WRITER_VERSION &&
    (reader < OLDEST_SUPPORTED_READER_VERSION || writer < OLDEST_SUPPORTED_WRITER_VERSION)
  );
}
/** A capability outside the supported range, older or newer, is a format refusal, never damage. */
export function requireIdentityCapabilities(identity: OwnerIdentity): void {
  const reader = identity.reader,
    writer = identity.writer;
  if (reader > DURABLE_READER_VERSION || writer > DURABLE_WRITER_VERSION)
    throw new DurableFormatError(
      `Native fence requires reader ${String(reader)} / writer ${String(writer)}`,
    );
  if (predatesSupport(reader, writer))
    throw new DurableFormatError(
      `Native fence was written by an unsupported older build (reader ${String(reader)} / writer ${String(writer)}; this build opens reader ${String(OLDEST_SUPPORTED_READER_VERSION)}–${String(DURABLE_READER_VERSION)} / writer ${String(OLDEST_SUPPORTED_WRITER_VERSION)}–${String(DURABLE_WRITER_VERSION)})`,
      "older",
    );
}
export function encodeOwnerIdentity(identity: OwnerIdentity): Uint8Array {
  const bytes = new Uint8Array(OWNER_IDENTITY_BYTES),
    view = new DataView(bytes.buffer);
  view.setUint32(0, OWNER_MAGIC, true); // MNE2; prefix CRC lets old MNEP builds refuse the magic.
  view.setUint32(4, identity.epoch >>> 0, true);
  view.setUint32(8, Math.floor(identity.epoch / 2 ** 32), true);
  view.setUint32(12, xxHash32(bytes, 0, 0, 12), true);
  view.setUint32(16, identity.generation >>> 0, true);
  view.setUint32(20, Math.floor(identity.generation / 2 ** 32), true);
  view.setUint32(24, identity.reader, true);
  view.setUint32(28, identity.writer, true);
  view.setUint32(36, xxHash32(bytes, 0, 0, 36), true);
  return bytes;
}
/** Torn slots are recoverable; intact unknown vocabulary refuses before any fencing effect. */
export function decodeOwnerIdentity(bytes: Uint8Array): OwnerIdentity | null {
  if (bytes.length < 16) return null;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (view.getUint32(12, true) !== xxHash32(bytes, 0, 0, 12)) return null;
  // The magic is protected by the prefix CRC, even if an older header has only 16 bytes.
  if (view.getUint32(0, true) !== OWNER_MAGIC)
    throw new DurableFormatError("Unsupported native fence identity");
  if (bytes.length < OWNER_IDENTITY_BYTES || view.getUint32(36, true) !== xxHash32(bytes, 0, 0, 36))
    return null;

  const identity = {
    epoch: view.getUint32(4, true) + view.getUint32(8, true) * 2 ** 32,
    generation: view.getUint32(16, true) + view.getUint32(20, true) * 2 ** 32,
    reader: view.getUint32(24, true),
    writer: view.getUint32(28, true),
  };
  // Capabilities first: a record from another version is refused as such, whatever its other
  // fields say. The registry's reader/writer lanes then hold by construction, and only counters
  // and reserved bits remain, which are damage under a supported version.
  requireIdentityCapabilities(identity);
  if (identity.epoch < 1 || identity.generation < identity.epoch)
    throw new StoreCorruptionError("Malformed native fence identity");
  requireHeader("epochSlot", bytes, StoreCorruptionError);
  return identity;
}
/** IndexedDB has no torn-record recovery: a present invalid record is corruption. */
export function storedIdentity(value: unknown): OwnerIdentity {
  if (value === undefined) return EMPTY_IDENTITY;
  if (!(value instanceof ArrayBuffer))
    throw new StoreCorruptionError("Unsupported or malformed native fence record");
  if (value.byteLength < 16) throw new StoreCorruptionError("Malformed native fence length");
  // Recognize a checksummed future magic/floor before applying this layout's exact length.
  const identity = decodeOwnerIdentity(
    new Uint8Array(value, 0, Math.min(value.byteLength, OWNER_IDENTITY_BYTES)),
  );
  if (value.byteLength !== OWNER_IDENTITY_BYTES)
    throw new StoreCorruptionError("Malformed native fence length");
  if (identity === null) throw new StoreCorruptionError("Malformed native fence checksum");
  return identity;
}
/** Length-prefix the logical name: arbitrary names cannot alias an identity suffix. */
export function identityOwnerName(name: string, identity: OwnerIdentity): string {
  return `minnow-owner:${String(name.length)}:${name}:${String(identity.epoch)}:${String(identity.generation)}:${String(identity.reader)}:${String(identity.writer)}`;
}
export function identityGateName(name: string, identity: OwnerIdentity): string {
  return `minnow-gate:${identityOwnerName(name, identity)}`;
}

/** A held-name snapshot is only an acquisition hint. The native CAS still requires equality. */
export function identityFromNames(
  name: string,
  names: readonly string[],
): OwnerIdentity | undefined {
  const prefix = `minnow-owner:${String(name.length)}:${name}:`;
  let found: OwnerIdentity | undefined;
  for (const held of names) {
    if (!held.startsWith(prefix)) continue;
    const parts = held.slice(prefix.length).split(":").map(Number);
    if (parts.length !== 4 || parts.some((part) => !Number.isSafeInteger(part) || part < 0))
      continue;
    const [epoch, generation, reader, writer] = parts as [number, number, number, number];
    if (
      found === undefined ||
      generation > found.generation ||
      (generation === found.generation && epoch > found.epoch)
    )
      found = { epoch, generation, reader, writer };
  }
  if (
    found !== undefined &&
    (found.epoch !== 0 || found.generation !== 0 || found.reader !== 0 || found.writer !== 0)
  )
    requireIdentityCapabilities(found);
  return found;
}

/** Default wait (ms) for a closing owner to release its locks before deletion refuses. */
export const DEFAULT_DELETE_IN_USE_TIMEOUT_MS = 1_000;

/** Minimal `navigator.locks` surface used to coordinate database deletion. */
export interface DeleteLockManagerLike {
  query?(): Promise<{ held?: ReadonlyArray<{ name?: string }> }>;
  request(
    name: string,
    options: { signal?: AbortSignal; ifAvailable?: boolean },
    callback: (lock: unknown) => Promise<void>,
  ): Promise<unknown>;
}

/** Host election lock name (`owner/election.ts:hostLockName`) acquired exclusively during deletion. */
export function deleteHostLockName(name: string): string {
  return `minnow:${name}:host`;
}

/** Like an owner's own lock (`owner/election.ts:ownerAliveLockName`): the host lock is in use. */
const deleteAliveLockName = (name: string): string =>
  `${deleteHostLockName(name)}:${crypto.randomUUID()}`;

/** Whether any held Web Lock indicates an active storage fence, backend lease, or client liveness lock for `name`. */
export function isStorageFenceHeld(name: string, heldNames: readonly string[]): boolean {
  const fencePrefix = `minnow-owner:${String(name.length)}:${name}:`;
  const gatePrefix = `minnow-gate:${fencePrefix}`;
  const ownerLock = `minnow:${name}`;
  const clientPrefix = `minnow:${name}:client:`;
  for (const held of heldNames) {
    if (
      held.startsWith(fencePrefix) ||
      held.startsWith(gatePrefix) ||
      held === ownerLock ||
      held.startsWith(clientPrefix)
    )
      return true;
  }
  return false;
}

function inUseDeleteError(name: string, waitedMs: number): StoreLockedError {
  const error = new StoreLockedError(name, waitedMs);
  error.message = `Cannot delete database "${name}" while it is open; close all connections first`;
  return error;
}

async function waitForLockPoll(ms: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- AbortSignal.reason may be any caller value.
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

async function waitForStorageFencesToClear(
  name: string,
  locks: DeleteLockManagerLike,
  deadline: number,
  waitedMs: number,
  signal?: AbortSignal,
): Promise<void> {
  if (typeof locks.query !== "function") return;
  for (;;) {
    signal?.throwIfAborted();
    const snapshot = await locks.query();
    const heldNames =
      snapshot.held?.flatMap(({ name: lockName }) => (lockName === undefined ? [] : [lockName])) ??
      [];
    if (!isStorageFenceHeld(name, heldNames)) return;
    const remaining = deadline - Date.now();
    if (remaining <= 0) throw inUseDeleteError(name, waitedMs);
    await waitForLockPoll(Math.min(25, remaining), signal);
  }
}

/**
 * Acquires the database's exclusive host lock (`minnow:<name>:host`) and waits (up to
 * `inUseTimeoutMs`) for any active storage fence or client liveness locks to clear *before*
 * touching OPFS or calling `indexedDB.deleteDatabase`. Holding the host lock while `run` executes
 * also prevents concurrent tabs from electing a new owner mid-deletion. Falls back to
 * `globalThis.navigator?.locks` whenever `options.locks` is omitted.
 */
export async function withExclusiveDeleteLock<T>(
  name: string,
  options: {
    readonly locks?: DeleteLockManagerLike;
    readonly inUseTimeoutMs?: number;
    readonly signal?: AbortSignal;
  },
  run: () => Promise<T>,
): Promise<T> {
  const { signal, inUseTimeoutMs = DEFAULT_DELETE_IN_USE_TIMEOUT_MS } = options;
  if (!Number.isSafeInteger(inUseTimeoutMs) || inUseTimeoutMs < 0)
    throw new RangeError("inUseTimeoutMs must be a non-negative safe integer");
  signal?.throwIfAborted();
  const locks =
    options.locks ??
    (globalThis as { readonly navigator?: { readonly locks?: DeleteLockManagerLike } }).navigator
      ?.locks;
  if (locks === undefined || typeof locks.request !== "function") {
    return run();
  }

  const hostLock = deleteHostLockName(name);
  let result!: T;
  const exclusive = () =>
    locks.request(deleteAliveLockName(name), {}, async () => {
      await waitForStorageFencesToClear(name, locks, deadline, inUseTimeoutMs, signal);
      signal?.throwIfAborted();
      result = await run();
    });
  const deadline = Date.now() + inUseTimeoutMs;

  if (inUseTimeoutMs === 0) {
    await locks.request(hostLock, { ifAvailable: true }, async (lock) => {
      if (lock === null) throw inUseDeleteError(name, inUseTimeoutMs);
      await exclusive();
    });
    return result;
  }

  const lockAbort = new AbortController();
  const state = { entered: false, timedOut: false };
  const onCallerAbort = () => {
    if (!state.entered) lockAbort.abort(signal?.reason);
  };
  signal?.addEventListener("abort", onCallerAbort, { once: true });
  const timer = setTimeout(() => {
    if (!state.entered) {
      state.timedOut = true;
      lockAbort.abort(inUseDeleteError(name, inUseTimeoutMs));
    }
  }, inUseTimeoutMs);

  try {
    await locks.request(hostLock, { signal: lockAbort.signal }, async () => {
      state.entered = true;
      clearTimeout(timer);
      signal?.removeEventListener("abort", onCallerAbort);
      await exclusive();
    });
    return result;
  } catch (error) {
    if (!state.entered) {
      if (signal?.aborted) throw signal.reason;
      if (state.timedOut) throw inUseDeleteError(name, inUseTimeoutMs);
    }
    throw error;
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", onCallerAbort);
  }
}
