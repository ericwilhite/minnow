import { expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { opfsDatabaseExists } from "./store.js";

it("distinguishes an absent database from a failed OPFS lookup", async () => {
  const shim = new MemoryOpfs();
  const namespace = await shim.root.getDirectoryHandle("minnowdb", { create: true });
  await namespace.getDirectoryHandle("orders", { create: true });

  await expect(opfsDatabaseExists({ name: "orders", root: shim.root })).resolves.toBe(true);
  await expect(opfsDatabaseExists({ name: "missing", root: shim.root })).resolves.toBe(false);

  await namespace.getFileHandle("damaged", { create: true });
  await expect(opfsDatabaseExists({ name: "damaged", root: shim.root })).rejects.toMatchObject({
    name: "TypeMismatchError",
  });

  const unavailable = {
    getDirectoryHandle: async () => {
      throw new DOMException("OPFS backend unavailable", "UnknownError");
    },
  } as unknown as FileSystemDirectoryHandle;
  await expect(opfsDatabaseExists({ name: "orders", root: unavailable })).rejects.toMatchObject({
    name: "UnknownError",
  });

  const denied = {
    getDirectoryHandle: async () => {
      throw new DOMException("Permission denied", "SecurityError");
    },
  } as unknown as FileSystemDirectoryHandle;
  await expect(opfsDatabaseExists({ name: "orders", root: denied })).rejects.toMatchObject({
    name: "SecurityError",
  });
});

function withNavigator(value: unknown, run: () => Promise<void>): Promise<void> {
  const originalNavigator = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  Object.defineProperty(globalThis, "navigator", { configurable: true, value });
  return run().finally(() => {
    if (originalNavigator === undefined) delete (globalThis as { navigator?: Navigator }).navigator;
    else Object.defineProperty(globalThis, "navigator", originalNavigator);
  });
}

it("answers absent when this context has no OPFS API", async () => {
  await withNavigator({}, async () => {
    await expect(opfsDatabaseExists({ name: "orders" })).resolves.toBe(false);
  });
});

it("answers absent when navigator.storage.getDirectory refuses OPFS in private browsing", async () => {
  for (const [name, message] of [
    ["SecurityError", "Security error when calling GetDirectory"],
    ["UnknownError", "The operation failed for an unknown transient reason"],
    ["NotSupportedError", "OPFS is not supported in this context"],
  ] as const) {
    await withNavigator(
      {
        storage: {
          getDirectory: async () => {
            throw new DOMException(message, name);
          },
        },
      },
      async () => {
        await expect(opfsDatabaseExists({ name: "orders" }), name).resolves.toBe(false);
      },
    );
  }
  // Also accept cross-realm / non-DOMException error objects carrying a refusal name.
  await withNavigator(
    {
      storage: {
        getDirectory: async () => {
          throw Object.assign(new Error("Security error when calling GetDirectory"), {
            name: "SecurityError",
          });
        },
      },
    },
    async () => {
      await expect(opfsDatabaseExists({ name: "orders" })).resolves.toBe(false);
    },
  );
});

it("propagates unexpected navigator.storage.getDirectory failures", async () => {
  for (const name of ["QuotaExceededError", "InvalidStateError"] as const) {
    await withNavigator(
      {
        storage: {
          getDirectory: async () => {
            throw new DOMException("Unexpected OPFS failure", name);
          },
        },
      },
      async () => {
        await expect(opfsDatabaseExists({ name: "orders" }), name).rejects.toMatchObject({ name });
      },
    );
  }
});
