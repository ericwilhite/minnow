import { expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { OwnershipLostError, StoreCorruptionError } from "./contract.js";
import { createOpfsBackend, encodeEpochSlot, EPOCH_SLOT_BYTES } from "./opfs.js";
import { OWNER_IDENTITY_BYTES } from "./owner-identity.js";
import { SimLocks } from "./sim-disk.js";

it("checks both epoch slots from one snapshot per inspection and checks again under lock", async () => {
  const disk = new MemoryOpfs();
  const image = new Uint8Array(EPOCH_SLOT_BYTES + OWNER_IDENTITY_BYTES);
  image.set(encodeEpochSlot(7));
  image.set(encodeEpochSlot(8), EPOCH_SLOT_BYTES);
  disk.writeFileBytes("epoch", image);
  const root = disk.root;
  let snapshots = 0;
  let stale: Blob | undefined;
  const directory = {
    keys: () => root.keys(),
    entries: () => root.entries(),
    async getFileHandle(name: string, options?: { create?: boolean }) {
      const handle = await root.getFileHandle(name, options);
      return {
        createSyncAccessHandle: () => handle.createSyncAccessHandle(),
        async getFile() {
          if (name === "epoch") {
            snapshots++;
            if (stale !== undefined) return stale;
          }
          return handle.getFile();
        },
      };
    },
  };
  const backend = createOpfsBackend({ name: "db", directory, locks: new SimLocks() });
  const lease = await backend.acquire();
  try {
    expect(lease.epoch).toBe(9);
    expect(snapshots).toBe(2);
  } finally {
    await lease.release();
  }
  // Both read-only inspections can lag a departing writer. The exclusive handle
  // must reject that obsolete identity before it can advance the current one.
  const current = disk.readFileBytes("epoch");
  stale = new Blob([image]);
  await expect(backend.acquire()).rejects.toThrow(OwnershipLostError);
  expect(disk.readFileBytes("epoch")).toEqual(current);
  stale = undefined;

  // A truncated second slot cannot hide a valid first slot.
  disk.writeFileBytes("epoch", image.slice(0, EPOCH_SLOT_BYTES + 15));
  const reopened = await backend.acquire();
  try {
    expect(reopened.epoch).toBe(8);
  } finally {
    await reopened.release();
  }
});

it("refuses a used store with two torn identities before any mutation", async () => {
  const disk = new MemoryOpfs();
  disk.writeFileBytes("epoch", new Uint8Array(2 * EPOCH_SLOT_BYTES));
  disk.writeFileBytes("data", new Uint8Array([1]));
  let mutations = 0;
  disk.setWriteFault(() => {
    mutations++;
  });
  const backend = createOpfsBackend({ name: "db", directory: disk.root, locks: new SimLocks() });
  await expect(backend.acquire()).rejects.toThrow(StoreCorruptionError);
  expect(mutations).toBe(0);
});

it("asks an adapter for one thing at a time", async () => {
  const { root } = new MemoryOpfs();
  let running = 0;
  const alone = async <T>(work: () => Promise<T>): Promise<T> => {
    if (running++ > 0) throw new Error("concurrent adapter request");
    try {
      await Promise.resolve();
      return await work();
    } finally {
      running--;
    }
  };
  const directory = {
    keys: () => root.keys(),
    getFileHandle: (name: string, options?: { create?: boolean }) =>
      alone(async () => {
        const handle = await root.getFileHandle(name, options);
        return {
          createSyncAccessHandle: () => alone(() => handle.createSyncAccessHandle()),
          getFile: () => alone(() => handle.getFile()),
        };
      }),
  };
  const backend = createOpfsBackend({ name: "db", directory, locks: new SimLocks() });
  // The second time there are files to inspect.
  for (let round = 0; round < 2; round++) await (await backend.acquire()).release();
});
