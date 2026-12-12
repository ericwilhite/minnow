import { chooseBackend, deleteDatabase } from "@minnowdb/core/storage/auto";
import type { EngineDriver } from "./session";
import { createMinnowDriver, datasetStorageName } from "./minnow";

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
  deleteDataset: (materialization) => deleteDatabase(materialization.storageName),
});
