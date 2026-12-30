import {
  DurableFormatError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  MinnowDatabase,
  StoreConflictError,
  StoreCorruptionError,
  StoreQuotaError,
} from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { describe, expect, it } from "vitest";
import { retailBatches, retailDefinition } from "./retail";
import { isLoaded, isRecoverablePlaygroundStoreError, loadRetailDataset } from "./load";

describe("playground dataset lifecycle", () => {
  it("does not mistake an interrupted build for a complete dataset", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const scale = 0.001;
      await database.migrate(retailDefinition);
      let inserted = false;
      for (const batch of retailBatches({ scale })) {
        await database.insert(batch.table, batch.rows);
        inserted = true;
        break;
      }
      expect(inserted).toBe(true);

      expect(await isLoaded(database, scale)).toBeUndefined();
      const rows = await loadRetailDataset(database, { scale });
      expect(await isLoaded(database, scale)).toEqual({ rows });
    } finally {
      await database.close();
    }
  });

  it("requires an exact scale receipt and rebuilds without duplicate rows", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const scale = 0.001;
      const firstRows = await loadRetailDataset(database, { scale });
      expect(firstRows).toBeGreaterThan(0);
      expect(await isLoaded(database, scale * 2)).toBeUndefined();

      const rebuiltRows = await loadRetailDataset(database, { scale });
      expect(rebuiltRows).toBe(firstRows);
      expect(await isLoaded(database, scale)).toEqual({ rows: firstRows });
      const counted = await database.query("SELECT COUNT(*) AS count FROM products");
      expect(counted.rows()[0]?.count).toBeGreaterThan(0);
    } finally {
      await database.close();
    }
  });

  it("auto-recovers only outdated beta formats, conflicts, and corruption", () => {
    expect(
      isRecoverablePlaygroundStoreError(
        new DurableFormatError("Unknown rootSlot manifest format: 16", "older"),
      ),
    ).toBe(true);
    expect(isRecoverablePlaygroundStoreError(new StoreCorruptionError("corrupt"))).toBe(true);
    expect(isRecoverablePlaygroundStoreError(new LogCorruptionError("corrupt log"))).toBe(true);
    expect(isRecoverablePlaygroundStoreError(new ManifestCorruptionError("corrupt manifest"))).toBe(
      true,
    );
    expect(isRecoverablePlaygroundStoreError(new StoreConflictError("conflict"))).toBe(true);

    expect(isRecoverablePlaygroundStoreError(new DurableFormatError("newer format", "newer"))).toBe(
      false,
    );
    expect(
      isRecoverablePlaygroundStoreError(new LegacyDataError("indexeddb", "minnow-playground")),
    ).toBe(false);
    expect(isRecoverablePlaygroundStoreError(new StoreQuotaError("disk full"))).toBe(false);
    expect(isRecoverablePlaygroundStoreError(new Error("generic"))).toBe(false);
  });
});
