// @vitest-environment happy-dom
import { MinnowDatabase } from "@minnowdb/core";
import { SnapshotFormatError, SnapshotVersionError } from "@minnowdb/core/snapshots";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import type { LegacySnapshotSummary as SnapshotSummary } from "../types.js";
import { describe, expect, it, vi } from "vitest";
import {
  confirmRestore,
  createSnapshotActions,
  describeExport,
  describeLoad,
  describeSnapshotError,
  snapshotFileName,
  summaryOf,
} from "./snapshot.js";
import { formatBytes } from "../format.js";
import type { ConfirmLayer, ConfirmRequest } from "../confirm.js";

const summary: SnapshotSummary = {
  formatVersion: 1,
  version: 42,
  createdAt: "2026-08-16T10:11:12.000Z",
  tableCount: 5,
  blockCount: 31,
  payloadBytes: 3_100_000,
  byteLength: 3_145_728,
};

describe("formatBytes", () => {
  it("keeps a size readable at every scale", () => {
    expect(formatBytes(0)).toBe("0 B");
    expect(formatBytes(999)).toBe("999 B");
    expect(formatBytes(1024)).toBe("1.0 KB");
    expect(formatBytes(1024 * 1024)).toBe("1.0 MB");
    expect(formatBytes(12 * 1024 * 1024)).toBe("12 MB");
    expect(formatBytes(3 * 1024 * 1024 * 1024)).toBe("3.0 GB");
    // Nothing above the largest unit; a terabyte snapshot still reads as gigabytes.
    expect(formatBytes(4096 * 1024 * 1024 * 1024)).toBe("4096 GB");
  });
});

describe("snapshotFileName", () => {
  it("names the file after the version inside it and the day it was taken", () => {
    expect(snapshotFileName(summary, new Date("2026-08-17T23:30:00Z"))).toBe(
      "minnow-v42-2026-08-17.minnow",
    );
  });
});

describe("describeExport", () => {
  it("says what is happening at each phase", () => {
    expect(describeExport({ phase: "reading", transferredBytes: 0, totalBytes: 0 })).toMatch(
      /reading/,
    );
    expect(describeExport({ phase: "transfer", transferredBytes: 512, totalBytes: 2048 })).toBe(
      "copying 25%",
    );
    expect(describeExport({ phase: "done", transferredBytes: 2048, totalBytes: 2048 })).toBe(
      "read 2.0 KB",
    );
  });

  it("counts bytes while the total is unknown, as a 1.0 export streams", () => {
    expect(describeExport({ phase: "transfer", transferredBytes: 0, totalBytes: 0 })).toBe(
      "copying 0 B",
    );
    expect(describeExport({ phase: "transfer", transferredBytes: 3 << 20, totalBytes: 0 })).toBe(
      "copying 3.0 MB",
    );
  });
});

describe("describeLoad", () => {
  it("reports blocks by fraction and the catalog by name", () => {
    expect(describeLoad({ phase: "blocks", writtenBytes: 3, totalBytes: 4 })).toBe("writing 75%");
    expect(describeLoad({ phase: "catalog", writtenBytes: 4, totalBytes: 4 })).toMatch(/catalog/);
    expect(describeLoad({ phase: "done", writtenBytes: 4096, totalBytes: 4096 })).toBe(
      "wrote 4.0 KB",
    );
  });
});

describe("progress of a real 1.0 snapshot", () => {
  it("moves while an export and a restore run", async () => {
    const source = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const copy = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      // Random bytes as text do not compress away, so the file spans several 1 MiB chunks.
      await source.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
      const body = (): string =>
        Array.from(crypto.getRandomValues(new Uint8Array(48 << 10)), (byte) =>
          byte.toString(16).padStart(2, "0"),
        ).join("");
      for (let id = 0; id < 96; id += 1) {
        await source.execute("INSERT INTO notes VALUES ($1, $2)", [id, body()]);
      }
      const copying: string[] = [];
      const bytes = await source.exportSnapshot({
        onProgress: (progress) => {
          if (progress.phase === "transfer") copying.push(describeExport(progress));
        },
      });
      expect(new Set(copying).size).toBeGreaterThan(2);

      const writing: string[] = [];
      await copy.importSnapshot(bytes, {
        onProgress: (progress) => {
          if (progress.phase === "blocks") writing.push(describeLoad(progress));
        },
      });
      expect(new Set(writing).size).toBeGreaterThan(2);
    } finally {
      await source.close();
      await copy.close();
    }
  });
});

describe("confirmRestore", () => {
  it("spells out what the picked file holds before any of it is loaded", () => {
    const request = confirmRestore("backup.minnow", summary);
    expect(Object.fromEntries(request.facts)).toEqual({
      file: "backup.minnow",
      size: "3.0 MB",
      version: "42",
      tables: "5",
      taken: "2026-08-16T10:11:12.000Z",
      call: "importSnapshot(bytes)",
    });
    expect(request.warning).toMatch(/replaces the current database/i);
    expect(request.confirmLabel).toBe("Restore database");
  });
});

/** A real 1.0 snapshot, written by core's own exporter: two tables, three rows. */
async function realSnapshot(): Promise<Uint8Array> {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)");
    await db.execute("CREATE TABLE tags (id INT PRIMARY KEY)");
    await db.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    return await db.exportSnapshot();
  } finally {
    await db.close();
  }
}

const CRC_TABLE = Uint32Array.from({ length: 256 }, (_, n) => {
  let value = n;
  for (let bit = 0; bit < 8; bit += 1) value = (value >>> 1) ^ (value & 1 ? 0xedb88320 : 0);
  return value >>> 0;
});
function crc32(bytes: Uint8Array): number {
  let value = 0xffffffff;
  for (const byte of bytes) value = (value >>> 8) ^ (CRC_TABLE[(value ^ byte) & 255] ?? 0);
  return (value ^ 0xffffffff) >>> 0;
}

/**
 * What a newer Minnow writes: the same intact header (its CRC recomputed so it holds) with a
 * snapshot version this build does not read. The CRC is what separates this from damage.
 */
function asFutureVersion(bytes: Uint8Array, version = 2): Uint8Array {
  const future = bytes.slice();
  const view = new DataView(future.buffer);
  view.setUint16(4, version, true);
  view.setUint32(60, crc32(future.subarray(0, 60)), true);
  return future;
}

/** The same header bump without the CRC: a flipped version bit is damage, not a newer file. */
function asCorrupt(bytes: Uint8Array): Uint8Array {
  const corrupt = bytes.slice();
  corrupt[4] = (corrupt[4] ?? 0) ^ 0x02;
  return corrupt;
}

describe("summaryOf (core's snapshot reader)", () => {
  it("reads a valid snapshot's header and footer facts", async () => {
    const bytes = await realSnapshot();
    const summary = await summaryOf(bytes);
    expect(summary).toMatchObject({
      format: "portable-1.0",
      version: 1,
      tableCount: 2,
      rowCount: 3,
      byteLength: bytes.byteLength,
    });
    expect("sourceLsn" in summary && summary.sourceLsn).toBeGreaterThan(0);
  });

  it("refuses a corrupt snapshot as SnapshotFormatError, never a newer version", async () => {
    const bytes = await realSnapshot();
    await expect(summaryOf(asCorrupt(bytes))).rejects.toBeInstanceOf(SnapshotFormatError);
    await expect(summaryOf(bytes.subarray(0, 100))).rejects.toBeInstanceOf(SnapshotFormatError);
    await expect(summaryOf(new Uint8Array(8))).rejects.toBeInstanceOf(SnapshotFormatError);
  });

  it("refuses a future-version snapshot as SnapshotVersionError, not as corruption", async () => {
    const future = asFutureVersion(await realSnapshot(), 7);
    const error = await summaryOf(future).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(SnapshotVersionError);
    expect(error).not.toBeInstanceOf(SnapshotFormatError);
    expect(error).toMatchObject({ code: "MINNOW_SNAPSHOT_VERSION", version: 7, codecSet: 1 });
  });
});

describe("describeSnapshotError", () => {
  it("names a newer-version snapshot specifically and says nothing changed", () => {
    const text = describeSnapshotError(new SnapshotVersionError(3, 1));
    expect(text).toBe(
      "[MINNOW_SNAPSHOT_VERSION] Written by a newer Minnow (snapshot version 3, codec set 1). This build cannot read it. The file and the database are unchanged; load it with a newer Minnow.",
    );
    expect(text).not.toMatch(/damaged|corrupt|invalid/i);
  });

  it("matches by code, so an error rebuilt from the worker wire reads the same", () => {
    const wire = Object.assign(new Error("whatever the wire said"), {
      name: "SnapshotVersionError",
      code: "MINNOW_SNAPSHOT_VERSION",
    });
    expect(describeSnapshotError(wire)).toBe(
      "[MINNOW_SNAPSHOT_VERSION] Written by a newer Minnow. This build cannot read it. The file and the database are unchanged; load it with a newer Minnow.",
    );
  });

  it("calls corruption damage and leaves other errors to messageOf", () => {
    expect(describeSnapshotError(new SnapshotFormatError("Snapshot header CRC mismatch"))).toBe(
      "Damaged or not a Minnow snapshot: [MINNOW_SNAPSHOT_FORMAT] Snapshot header CRC mismatch",
    );
    expect(describeSnapshotError(new Error("disk full"))).toBe("disk full");
  });
});

describe("restore from a picked file", () => {
  async function pick(bytes: Uint8Array): Promise<{
    status: string;
    asked: ConfirmRequest[];
    imported: number;
  }> {
    const asked: ConfirmRequest[] = [];
    let imported = 0;
    const confirm: ConfirmLayer = {
      node: document.createElement("div"),
      ask: async (request) => {
        asked.push(request);
        return true;
      },
      dismiss: () => undefined,
    };
    const actions = createSnapshotActions({
      target: {
        listTables: async () => [],
        query: async () => ({ columns: [], columnDomains: [], rows: [] }),
        explain: async () => "",
        execute: async () => ({
          kind: "rows" as const,
          result: { columns: [], columnDomains: [], rows: [] },
        }),
        exportSnapshot: async () => new Uint8Array(),
        importSnapshot: async () => {
          imported += 1;
        },
      },
      confirm,
      write: true,
      onRestored: () => undefined,
    });
    const host = document.createElement("div");
    host.append(...actions.nodes);
    const picker = host.querySelector<HTMLInputElement>("input.snap-file");
    const chip = host.querySelector<HTMLElement>(".snap-status");
    if (picker === null || chip === null) throw new Error("Missing snapshot controls");
    const file = new File([bytes as Uint8Array<ArrayBuffer>], "picked.minnow");
    Object.defineProperty(picker, "files", { configurable: true, value: [file] });
    picker.dispatchEvent(new Event("change"));
    await vi.waitFor(() => {
      expect(chip.textContent).toMatch(/^(restored|Damaged|\[MINNOW_SNAPSHOT_VERSION\])/);
    });
    actions.destroy();
    return { status: chip.textContent, asked, imported };
  }

  it("confirms and restores a valid snapshot", async () => {
    const result = await pick(await realSnapshot());
    expect(result.status).toMatch(/^restored/);
    expect(result.imported).toBe(1);
    expect(Object.fromEntries(result.asked[0]?.facts ?? [])).toMatchObject({
      tables: "2",
      rows: "3",
    });
  });

  it("refuses a corrupt snapshot as damage before confirmation", async () => {
    const result = await pick(asCorrupt(await realSnapshot()));
    expect(result.status).toMatch(/^Damaged or not a Minnow snapshot: .*CRC mismatch/);
    expect(result.asked).toHaveLength(0);
    expect(result.imported).toBe(0);
  });

  it("refuses a newer-version snapshot with the newer-version message before confirmation", async () => {
    const result = await pick(asFutureVersion(await realSnapshot()));
    expect(result.status).toBe(
      "[MINNOW_SNAPSHOT_VERSION] Written by a newer Minnow (snapshot version 2, codec set 1). This build cannot read it. The file and the database are unchanged; load it with a newer Minnow.",
    );
    expect(result.asked).toHaveLength(0);
    expect(result.imported).toBe(0);
  });
});
