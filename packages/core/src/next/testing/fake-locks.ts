/**
 * An in-memory Web Locks implementation for Node tests of election, liveness and the broker,
 * following the platform semantics the storage probe measured (table 3): locks granted FIFO, shared
 * ones together, `ifAvailable` refused while held, `steal` rejecting the holder's request with
 * `AbortError`, abortable waits, `query()`. Each `context()` stands for one tab or worker; killing
 * it releases its locks and drops its waits, as closing a tab does.
 */
import type { WebLockManager } from "../web-locks.js";

interface Request {
  readonly shared: boolean;
  readonly context: FakeLockContext;
  readonly grant: () => void;
  readonly reject: (error: Error) => void;
}

interface Held {
  readonly shared: boolean;
  readonly context: FakeLockContext;
  readonly release: () => void;
  readonly steal: (error: Error) => void;
}

interface HeldInfo {
  readonly name: string;
  readonly clientId: string;
  readonly mode: string;
}

const abortError = (message: string): Error => {
  const error = new Error(message);
  error.name = "AbortError";
  return error;
};

interface LockOptions {
  readonly mode?: "exclusive" | "shared";
  readonly steal?: boolean;
  readonly signal?: AbortSignal;
  readonly ifAvailable?: boolean;
}

export class FakeLockRegistry {
  /** Never an empty list. */
  readonly #held = new Map<string, Held[]>();
  readonly #queues = new Map<string, Request[]>();

  context(): FakeLockContext {
    return new FakeLockContext(this);
  }

  held(name: string): boolean {
    return this.#held.has(name);
  }

  query(): { held: HeldInfo[]; pending: Array<{ name: string }> } {
    return {
      held: [...this.#held].flatMap(([name, held]) =>
        held.map(({ context, shared }) => ({
          name,
          clientId: context.id,
          mode: shared ? "shared" : "exclusive",
        })),
      ),
      pending: [...this.#queues].flatMap(([name, queue]) => queue.map(() => ({ name }))),
    };
  }

  request(
    context: FakeLockContext,
    name: string,
    options: LockOptions,
    callback: (lock: unknown) => Promise<void> | void,
  ): Promise<unknown> {
    if (context.dead) return Promise.reject(abortError("context is gone"));
    if (options.signal?.aborted === true) return Promise.reject(abortError("aborted"));
    const shared = options.mode === "shared";
    return new Promise((resolve, reject) => {
      const run = () => {
        let released = false;
        let stolen: ((error: Error) => void) | null = null;
        const release = () => {
          if (released) return;
          released = true;
          const others = this.#held.get(name)?.filter((other) => other !== held) ?? [];
          if (others.length === 0) this.#held.delete(name);
          else this.#held.set(name, others);
          this.#next(name);
        };
        const held: Held = {
          shared,
          context,
          release,
          steal: (error) => {
            stolen?.(error);
            released = true;
          },
        };
        this.#held.set(name, [...(this.#held.get(name) ?? []), held]);
        context.track(name);
        const result = (async () => callback({ name }))();
        stolen = (error) => {
          reject(error);
        };
        result.then(
          (value) => {
            if (!released) {
              release();
              resolve(value);
            }
          },
          (error: unknown) => {
            if (!released) {
              release();
              reject(error instanceof Error ? error : new Error(String(error)));
            }
          },
        );
      };
      const holders = this.#held.get(name) ?? [];
      const joins = shared && !this.#queues.has(name) && holders.every((held) => held.shared);
      if (holders.length === 0 || joins) {
        run();
        return;
      }
      if (options.steal === true) {
        this.#held.delete(name);
        for (const holder of holders) holder.steal(abortError("The lock was stolen"));
        run();
        return;
      }
      if (options.ifAvailable === true) {
        void Promise.resolve(callback(null)).then(resolve, reject);
        return;
      }
      const queue = this.#queues.get(name) ?? [];
      const request: Request = { shared, context, grant: run, reject };
      queue.push(request);
      this.#queues.set(name, queue);
      options.signal?.addEventListener(
        "abort",
        () => {
          const index = queue.indexOf(request);
          if (index >= 0) {
            queue.splice(index, 1);
            if (queue.length === 0) this.#queues.delete(name);
            reject(abortError("aborted"));
            this.#next(name); // Shared requests that waited behind this one.
          }
        },
        { once: true },
      );
    });
  }

  /** Grants what waits first, as far as the holders let it. */
  #next(name: string): void {
    for (;;) {
      const queue = this.#queues.get(name);
      const request = queue?.[0];
      const holders = this.#held.get(name) ?? [];
      if (queue === undefined || request === undefined) return;
      if (holders.length > 0 && !(request.shared && holders.every(({ shared }) => shared))) return;
      queue.shift();
      if (queue.length === 0) this.#queues.delete(name);
      request.grant();
    }
  }

  /** Releases every lock of `context` and drops its waits (a closed tab). */
  kill(context: FakeLockContext): void {
    for (const held of [...this.#held.values()].flat())
      if (held.context === context) held.release();
    for (const [name, queue] of this.#queues) {
      for (const request of queue.filter((waiting) => waiting.context === context)) {
        queue.splice(queue.indexOf(request), 1);
        request.reject(abortError("context is gone"));
      }
      if (queue.length === 0) this.#queues.delete(name);
      this.#next(name);
    }
  }
}

let nextContextId = 0;

export class FakeLockContext implements WebLockManager {
  dead = false;
  /** Like the platform's `clientId` in `query()`. */
  readonly id = `context-${String(++nextContextId)}`;
  readonly #registry: FakeLockRegistry;
  readonly #names = new Set<string>();

  constructor(registry: FakeLockRegistry) {
    this.#registry = registry;
  }

  track(name: string): void {
    this.#names.add(name);
  }

  request(
    name: string,
    options: LockOptions,
    callback: (lock: unknown) => Promise<void> | void,
  ): Promise<unknown> {
    return this.#registry.request(this, name, options, callback);
  }

  query(): Promise<{ held: HeldInfo[] }> {
    return Promise.resolve(this.#registry.query());
  }

  kill(): void {
    this.dead = true;
    this.#registry.kill(this);
  }
}
