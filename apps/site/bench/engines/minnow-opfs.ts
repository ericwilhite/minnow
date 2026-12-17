import { chooseBackend, deleteDatabase } from "@minnowdb/core/storage/auto";
import type { EngineDriver } from "./session";
import { createMinnowDriver, datasetStorageName } from "./minnow";

/**
 * Sums actual physical OPFS file sizes inside `minnow-core/<storageName>` (`data`, `log`,
 * `root-0`, `root-1`, `epoch`, `space-meta*`, `spill*`), matching the physical OPFS accounting
 * used for SQLite and DuckDB-Wasm.
 */
async function measureOpfsStoredBytes(storageName: string): Promise<number> {
  const storage = (
    globalThis as {
      navigator?: { storage?: { getDirectory?: () => Promise<FileSystemDirectoryHandle> } };
    }
  ).navigator?.storage;
  if (typeof storage?.getDirectory !== "function") return 0;
  const root = await storage.getDirectory();
  const namespace = await root.getDirectoryHandle("minnow-core", { create: false });
  const dir = await namespace.getDirectoryHandle(encodeURIComponent(storageName), {
    create: false,
  });
  let total = 0;
  for await (const [, handle] of (
    dir as unknown as { entries(): AsyncIterable<[string, FileSystemHandle]> }
  ).entries()) {
    if (handle.kind === "file") {
      total += (await (handle as FileSystemFileHandle).getFile()).size;
    }
  }
  return total;
}

export const minnowOpfsDriver: EngineDriver = createMinnowDriver({
  id: "minnow-opfs",
  persistence: "OPFS · 1.0 WAL + packed columnar extents",
  openBackend: async (record) => {
    const chosen = await chooseBackend(datasetStorageName(record, "minnow-opfs"), {
      navigator: globalThis.navigator,
      FileSystemFileHandle: globalThis.FileSystemFileHandle,
    });
    if (chosen.kind !== "opfs") {
      throw new Error(
        `OPFS sync access handles are not available in this browser (${chosen.opfsRefused ?? chosen.kind}).`,
      );
    }
    return chosen.backend;
  },
  storedBytes: (storageName) => measureOpfsStoredBytes(storageName),
  deleteDataset: (materialization) => deleteDatabase(materialization.storageName),
});
