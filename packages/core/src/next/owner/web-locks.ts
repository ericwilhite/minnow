/**
 * Watching for the end of whoever holds a lock: a queued request for it is granted once the holder
 * released it (or died).
 *
 * A page can stop for as long as it likes without a word (an open `alert()`, a debugger, a long
 * task). A lock that it was waiting for is then granted to it, and stays with it. So nobody may
 * need a lock that a page watches: it is one that a single owner holds and no other ever asks for,
 * and the watchers share it, so that they do not wait for each other either.
 */
import { ownedController } from "../signals.js";
import type { WebLockManager } from "../web-locks.js";
import { hostLockName } from "./election.js";

/** Whether an owner that just took the host lock has its own lock yet: asked after so many ms. */
const FIRST_LOOK_MS = 10;
const LONGEST_LOOK_MS = 200;

/**
 * The locks of the origin that somebody has for its own, without those that watchers share (one may
 * have stopped with it); undefined where they cannot be looked at.
 */
export async function ownLocks(locks: WebLockManager) {
  const state = await locks.query?.().catch(() => undefined);
  return state?.held?.filter(({ mode }) => mode !== "shared");
}

/**
 * Aborts `gone` when the holder of `name`, a lock that nobody else ever takes, has let go of it.
 * `stop()` cancels the wait.
 */
export function watchLock(
  locks: WebLockManager,
  name: string,
): { readonly gone: AbortSignal; readonly stop: () => void } {
  const gone = ownedController();
  // Handed to the Web Locks service, code outside the engine: a plain controller.
  const waiting = new AbortController();
  let granted = false;
  locks
    .request(name, { mode: "shared", signal: waiting.signal }, () => {
      granted = true;
    })
    // Signalled only once the grant is released again: a watcher acting on `gone` (asking the
    // broker, electing) must not find the lock held by its own watch.
    .then(() => {
      if (granted) gone.abort(new Error(`${name} was released`));
    })
    .catch(() => undefined);
  return {
    gone: gone.signal,
    stop: () => {
      waiting.abort();
    },
  };
}

/**
 * Aborts `gone` when the owner that has the host lock of `database` ends, or nobody has it. That lock
 * is only looked at (`query`): the owner's own lock (`ownerAliveLockName`) is the one to wait for.
 */
export function watchHost(
  locks: WebLockManager,
  database: string,
): { readonly gone: AbortSignal; readonly stop: () => void } {
  const gone = ownedController();
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let watch: ReturnType<typeof watchLock> | null = null;
  const end = () => {
    if (!stopped) gone.abort(new Error("the database owner is gone"));
  };
  const look = async (pause: number): Promise<void> => {
    const name = hostLockName(database);
    const held = await ownLocks(locks);
    if (stopped) return;
    const host = held?.find((lock) => lock.name === name);
    // Where locks cannot be looked at there is only the host lock itself.
    const own =
      locks.query === undefined
        ? name
        : held?.find(
            (lock) => lock.name?.startsWith(`${name}:`) && lock.clientId === host?.clientId,
          )?.name;
    if (held !== undefined && host === undefined) end();
    else if (own === undefined)
      // It starts, or is at its end.
      timer = setTimeout(() => void look(Math.min(2 * pause, LONGEST_LOOK_MS)), pause);
    else {
      watch = watchLock(locks, own);
      watch.gone.addEventListener("abort", end, { once: true });
    }
  };
  void look(FIRST_LOOK_MS);
  return {
    gone: gone.signal,
    stop: () => {
      stopped = true;
      clearTimeout(timer);
      watch?.stop();
    },
  };
}
