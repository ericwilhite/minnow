/** A backend whose operations a test can hold back, as a slow device would. */
import type { StorageBackend, StoreSession } from "../storage/contract.js";

/** `backend`; each `operation` of its sessions starts once `before` has settled. */
export function gatedBackend(
  backend: StorageBackend,
  operation: "publish" | "writeData" | "flushLog",
  before: () => Promise<void>,
): StorageBackend {
  const gated = (session: StoreSession): StoreSession => {
    if (operation === "publish") {
      const publish = session.publish.bind(session);
      return Object.assign(session, {
        publish: async (root: Uint8Array) => {
          await before();
          await publish(root);
        },
      });
    }
    if (operation === "flushLog") {
      const flushLog = session.flushLog.bind(session);
      return Object.assign(session, {
        flushLog: async () => {
          await before();
          await flushLog();
        },
      });
    }
    const writeData = session.writeData.bind(session);
    const held: StoreSession["writeData"] = async (offset, bytes, options) => {
      await before();
      await writeData(offset, bytes, options);
    };
    return Object.assign(session, { writeData: held });
  };
  return new Proxy(backend, {
    get(target, key) {
      if (key === "open")
        return async (lease: Parameters<StorageBackend["open"]>[0]) =>
          gated(await target.open(lease));
      const member: unknown = Reflect.get(target, key, target);
      return typeof member === "function" ? (member.bind(target) as unknown) : member;
    },
  });
}
