/**
 * `navigator.locks` as the `LockManagerLike` the fence lock and the owner's host lock use: a lock
 * is held until `release()`, and `lost` aborts when another context steals it.
 */

/** The slice of the Web Locks API ownership needs (`navigator.locks` adapts to it). */
export interface LockManagerLike {
  /** Snapshot of held names, for native OPFS platforms that deny Blob reads of held files. */
  query?(): Promise<readonly string[]>;
  /**
   * Resolves when `name` is held. With `steal`, takes it from the current holder, whose `lost`
   * signal aborts (the platform's AbortError on its request). `signal` cancels a wait.
   */
  request(
    name: string,
    options: { steal?: boolean; signal?: AbortSignal; ifAvailable?: boolean },
  ): Promise<HeldLock>;
}

/** `ifAvailable`: another context has the lock. */
export class LockTakenError extends Error {}

export interface HeldLock {
  /** Aborted when another context steals the lock. */
  readonly lost: AbortSignal;
  /** Releases the lock if still held. Idempotent. */
  release(): void;
}

/** The slice of `navigator.locks` used here. */
export interface WebLockManager {
  request(
    name: string,
    options: {
      readonly mode?: "exclusive" | "shared";
      readonly steal?: boolean;
      readonly signal?: AbortSignal;
      readonly ifAvailable?: boolean;
    },
    callback: (lock: unknown) => Promise<void> | void,
  ): Promise<unknown>;
  /** The origin's locks; `clientId` names the holding context (owner registration, broker). */
  query?(): Promise<{
    readonly held?: ReadonlyArray<{
      readonly name?: string;
      readonly clientId?: string;
      readonly mode?: string;
    }>;
  }>;
}

const toError = (reason: unknown): Error =>
  reason instanceof Error ? reason : new Error(String(reason));

/**
 * The lock is held while the request's callback promise is pending; `release` settles it. A steal
 * makes the holder's request reject with `AbortError` after the grant, which aborts `lost`. The
 * platform does not take `steal` and `signal` together, so a stealing request cannot be
 * cancelled; it is granted at once anyway.
 */
export function webLocks(locks: WebLockManager): LockManagerLike {
  return {
    ...(locks.query === undefined
      ? {}
      : {
          query: async () =>
            (await locks.query?.())?.held?.flatMap(({ name }) =>
              name === undefined ? [] : [name],
            ) ?? [],
        }),
    request(name, { steal, signal, ifAvailable }) {
      return new Promise<HeldLock>((resolve, reject) => {
        // Handed to the lock's holder: a plain controller followed by the engine through its owned
        // signal.
        const lost = new AbortController();
        let granted = false;
        let release!: () => void;
        const held = new Promise<void>((done) => {
          release = done;
        });
        locks
          .request(
            name,
            steal === true
              ? { steal }
              : ifAvailable === true
                ? { ifAvailable }
                : signal === undefined
                  ? {}
                  : { signal },
            (lock) => {
              if (lock === null) {
                reject(new LockTakenError(`${name} is taken`));
                return;
              }
              granted = true;
              resolve({ lost: lost.signal, release });
              return held;
            },
          )
          .catch((error: unknown) => {
            if (granted) lost.abort(toError(error));
            else reject(toError(error));
          });
      });
    },
  };
}

/** This context's `navigator.locks`, if it has them. */
export function contextLocks(): LockManagerLike | undefined {
  const { navigator } = globalThis as {
    readonly navigator?: { readonly locks?: WebLockManager };
  };
  return navigator?.locks === undefined ? undefined : webLocks(navigator.locks);
}

/** A persistent store without locks could have two owners writing it. */
export function requirePersistentLocks(
  locks: LockManagerLike | undefined,
  kind: "opfs" | "indexeddb",
): LockManagerLike {
  if (locks !== undefined) return locks;
  throw new Error(
    `Persistent ${kind} storage requires Web Locks (navigator.locks in a secure context); pass a custom locks manager or use MemoryBackend`,
  );
}
