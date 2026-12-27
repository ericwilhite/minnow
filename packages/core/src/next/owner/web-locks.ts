/**
 * `watchLock` queues a request for a lock someone else holds and reports when it is granted: the
 * holder released it (or died). It releases at once, so watching never blocks the holder's
 * successor. The owner watches a client's liveness lock with it; a client watches the host lock
 * while it needs an owner.
 */
import { ownedController } from "../signals.js";
import type { WebLockManager } from "../web-locks.js";

/**
 * Queues for `name` and aborts `gone` when it is granted (the holder let go). `stop()` cancels the
 * wait. The grant is released at once.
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
    .request(name, { signal: waiting.signal }, () => {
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
