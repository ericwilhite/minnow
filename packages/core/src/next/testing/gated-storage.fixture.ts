/** A backend whose operations a test can hold back, as a slow device would. */
import type { StorageBackend, StoreSession } from "../storage/contract.js";

/** `backend`; each `operation` of its sessions starts once `before` has settled. */
export function gatedBackend(
  backend: StorageBackend,
  operation: "publish" | "writeData",
  before: () => Promise<void>,
): StorageBackend {
  return new Proxy(backend, {
    get(target, key) {
      if (key === "open")
        return async (...args: Parameters<StorageBackend["open"]>): Promise<StoreSession> => {
          const session = await target.open(...args);
          const run = session[operation].bind(session) as (...input: unknown[]) => Promise<void>;
          return Object.assign(session, {
            [operation]: async (...input: unknown[]) => {
              await before();
              await run(...input);
            },
          });
        };
      const member: unknown = Reflect.get(target, key, target);
      return typeof member === "function" ? (member.bind(target) as unknown) : member;
    },
  });
}
