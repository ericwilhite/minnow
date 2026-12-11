import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as arrow from "apache-arrow";
import type { DatasetRecord, EngineMaterialization } from "./protocol";

const fake = vi.hoisted(() => ({
  packageVersion: "1.32.0",
  workerCreated: vi.fn(),
  workerTerminated: vi.fn(),
  instantiate: vi.fn(),
  open: vi.fn(),
  connect: vi.fn(),
  reset: vi.fn(),
  dropFiles: vi.fn(),
  terminate: vi.fn(),
  query: vi.fn<(sql: string) => Promise<arrow.Table>>(),
  prepare: vi.fn(),
  insertArrowFromIPCStream: vi.fn(),
  connectionClose: vi.fn(),
  selectBundle: vi.fn(),
}));

vi.mock("./engines/vendored", () => ({
  loadDuckdb: async () => ({
    arrow,
    bundles: {
      mvp: {
        mainModule: "/vendor/duckdb/duckdb-mvp.wasm",
        mainWorker: "/vendor/duckdb/duckdb-browser-mvp.worker.js",
      },
      eh: {
        mainModule: "/vendor/duckdb/duckdb-eh.wasm",
        mainWorker: "/vendor/duckdb/duckdb-browser-eh.worker.js",
      },
    },
    duckdb: {
      get PACKAGE_VERSION() {
        return fake.packageVersion;
      },
      DuckDBAccessMode: { READ_WRITE: 3 },
      VoidLogger: class {
        log(): void {
          // no-op
        }
      },
      selectBundle: fake.selectBundle,
      AsyncDuckDB: class {
        instantiate = fake.instantiate;
        open = fake.open;
        connect = fake.connect;
        reset = fake.reset;
        dropFiles = fake.dropFiles;
        terminate = fake.terminate;
      },
    },
  }),
}));

const { duckdbDriver, DUCKDB_PERSISTENCE_LABEL, DUCKDB_REQUIRED_PACKAGE_VERSION } =
  await import("./engines/duckdb");

function makeRecord(overrides: Partial<DatasetRecord> = {}): DatasetRecord {
  return {
    id: "audit",
    createdAt: new Date(0).toISOString(),
    scale: 0.1,
    totalRows: 0,
    tableRows: {},
    compression: "raw",
    targetBlockBytes: 1_048_576,
    durability: "relaxed",
    secondaryIndexes: "none",
    engines: {},
    ...overrides,
  };
}

function stubWorker() {
  vi.stubGlobal(
    "Worker",
    class FakeWorker {
      constructor(url: string) {
        fake.workerCreated(url);
      }
      terminate() {
        fake.workerTerminated();
      }
    },
  );
}

function stubOpfs(files: Map<string, number>) {
  const removeEntry = vi.fn(async (name: string) => {
    if (!files.has(name)) throw new DOMException("not found", "NotFoundError");
    files.delete(name);
  });
  const getFileHandle = vi.fn(async (name: string) => {
    const size = files.get(name);
    if (size === undefined) throw new DOMException("not found", "NotFoundError");
    return { getFile: async () => ({ size }) };
  });
  vi.stubGlobal("navigator", {
    storage: {
      getDirectory: async () => ({ removeEntry, getFileHandle }),
    },
  });
  return { removeEntry, getFileHandle };
}

function tableOf(columns: Record<string, arrow.Vector>): arrow.Table {
  return new arrow.Table(columns);
}

beforeEach(() => {
  fake.packageVersion = DUCKDB_REQUIRED_PACKAGE_VERSION;
  fake.selectBundle.mockResolvedValue({
    mainModule: "/vendor/duckdb/duckdb-eh.wasm",
    mainWorker: "/vendor/duckdb/duckdb-browser-eh.worker.js",
  });
  fake.instantiate.mockResolvedValue(undefined);
  fake.open.mockResolvedValue(undefined);
  fake.reset.mockResolvedValue(undefined);
  fake.dropFiles.mockResolvedValue(undefined);
  fake.terminate.mockResolvedValue(undefined);
  fake.insertArrowFromIPCStream.mockResolvedValue(undefined);
  fake.connectionClose.mockResolvedValue(undefined);
  fake.query.mockResolvedValue(tableOf({ ok: arrow.vectorFromArray([1], new arrow.Float64()) }));
  fake.prepare.mockResolvedValue({
    query: vi.fn(async () => tableOf({ ok: arrow.vectorFromArray([1], new arrow.Float64()) })),
    close: vi.fn(async () => undefined),
  });
  fake.connect.mockResolvedValue({
    query: fake.query,
    prepare: fake.prepare,
    insertArrowFromIPCStream: fake.insertArrowFromIPCStream,
    close: fake.connectionClose,
  });
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.clearAllMocks();
});

describe("DuckDB-Wasm durable OPFS lifecycle", () => {
  it("refuses to run when OPFS is unavailable and never falls back to :memory:", async () => {
    stubWorker();
    vi.stubGlobal("navigator", {});
    await expect(
      duckdbDriver.loadDataset({
        record: makeRecord(),
        checkCancelled: () => undefined,
        report: () => undefined,
      }),
    ).rejects.toThrow(/OPFS.*in-memory fallback is disabled/i);
    expect(fake.open).not.toHaveBeenCalled();
    expect(fake.workerCreated).not.toHaveBeenCalled();
  });

  it("refuses to run when OPFS getDirectory rejects (e.g. private browsing) without :memory: fallback", async () => {
    stubWorker();
    vi.stubGlobal("navigator", {
      storage: {
        getDirectory: async () => {
          throw new DOMException("Storage disabled in private mode", "SecurityError");
        },
      },
    });
    await expect(
      duckdbDriver.loadDataset({
        record: makeRecord(),
        checkCancelled: () => undefined,
        report: () => undefined,
      }),
    ).rejects.toThrow(/OPFS could not be opened.*in-memory fallback is disabled/i);
    expect(fake.open).not.toHaveBeenCalled();
  });

  it("refuses to retry with :memory: when opening opfs:// fails and terminates its worker", async () => {
    stubWorker();
    stubOpfs(new Map([["mdb-dataset-audit.duckdb", 4096]]));
    fake.open.mockRejectedValueOnce(new Error("SyncAccessHandle denied"));
    await expect(duckdbDriver.openSession(makeRecord())).rejects.toThrow(
      /failed to open durable OPFS database opfs:\/\/mdb-dataset-audit\.duckdb.*in-memory fallback is disabled/i,
    );
    expect(fake.open).toHaveBeenCalledTimes(1);
    expect(fake.open).toHaveBeenCalledWith(
      expect.objectContaining({
        path: "opfs://mdb-dataset-audit.duckdb",
        accessMode: 3,
      }),
    );
    expect(fake.workerTerminated).toHaveBeenCalledOnce();
  });

  it("refuses non-1.32.0 DuckDB-Wasm builds that silently keep opfs:// in memory", async () => {
    stubWorker();
    stubOpfs(new Map([["mdb-dataset-audit.duckdb", 4096]]));
    fake.packageVersion = "1.33.0-dev1";
    await expect(duckdbDriver.openSession(makeRecord())).rejects.toThrow(
      /requires @duckdb\/duckdb-wasm@1\.32\.0; loaded 1\.33\.0-dev1/,
    );
    expect(fake.open).not.toHaveBeenCalled();
  });

  it("refuses to mark a dataset ready when the OPFS file is 0 bytes after CHECKPOINT and close", async () => {
    stubWorker();
    stubOpfs(new Map());
    await expect(
      duckdbDriver.loadDataset({
        record: makeRecord(),
        checkCancelled: () => undefined,
        report: () => undefined,
      }),
    ).rejects.toThrow(/0 bytes on disk after CHECKPOINT and close.*refusing silent in-memory/i);
    expect(fake.workerCreated).toHaveBeenCalledTimes(1);
    expect(fake.workerTerminated).toHaveBeenCalledTimes(1);
  });

  it("persists to OPFS, checkpoints, closes, reopens in a fresh worker, and verifies row count", async () => {
    stubWorker();
    const files = new Map<string, number>();
    stubOpfs(files);
    fake.query.mockImplementation(async (sql: string) => {
      if (sql === "CHECKPOINT") {
        files.set("mdb-dataset-audit.duckdb", 262_144);
        return tableOf({});
      }
      if (sql.includes("COUNT(*) AS row_count FROM orders")) {
        // scale 0.1 -> Math.ceil(1000 * 0.1) = 100 orders
        return tableOf({ row_count: arrow.vectorFromArray([100], new arrow.Float64()) });
      }
      if (sql.includes("SELECT version() AS version")) {
        return tableOf({ version: arrow.vectorFromArray(["v1.4.2"], new arrow.Utf8()) });
      }
      return tableOf({});
    });

    const materialization = await duckdbDriver.loadDataset({
      record: makeRecord(),
      checkCancelled: () => undefined,
      report: () => undefined,
    });

    // Opened twice in two distinct workers: initial write + post-CHECKPOINT reopen verification.
    expect(fake.workerCreated).toHaveBeenCalledTimes(2);
    expect(fake.workerCreated).toHaveBeenNthCalledWith(
      1,
      "/vendor/duckdb/duckdb-browser-eh.worker.js",
    );
    expect(fake.workerCreated).toHaveBeenNthCalledWith(
      2,
      "/vendor/duckdb/duckdb-browser-eh.worker.js",
    );
    expect(fake.open).toHaveBeenCalledTimes(2);
    for (const [config] of fake.open.mock.calls) {
      expect(config).toMatchObject({
        path: "opfs://mdb-dataset-audit.duckdb",
        accessMode: 3,
      });
    }
    expect(fake.dropFiles).toHaveBeenCalledWith([
      "opfs://mdb-dataset-audit.duckdb",
      "opfs://mdb-dataset-audit.duckdb.wal",
    ]);
    expect(fake.workerTerminated).toHaveBeenCalledTimes(2);
    expect(materialization).toMatchObject({
      engine: "duckdb",
      status: "ready",
      storageName: "mdb-dataset-audit.duckdb",
      version: "1.32.0 (v1.4.2)",
      persistence: DUCKDB_PERSISTENCE_LABEL,
      storedBytes: 262_144,
      dataStoredBytes: 262_144,
      indexStoredBytes: 0,
    });
  });

  it("checkpoints durable writes in openWriteSession", async () => {
    stubWorker();
    stubOpfs(new Map([["mdb-dataset-audit.duckdb", 8192]]));
    const session = await duckdbDriver.openWriteSession(makeRecord());
    const target = await session.createTable({
      name: "bw_test",
      primaryKey: "key_id",
      columns: [
        { name: "key_id", type: "number" },
        { name: "payload_num", type: "number" },
      ],
    });
    const apply = target.prepareInsert({
      rowCount: 1,
      columns: { key_id: [1], payload_num: [42] },
    });
    fake.query.mockClear();
    await apply();
    expect(fake.query.mock.calls.map(([sql]) => sql)).toEqual([
      "BEGIN TRANSACTION",
      "COMMIT",
      "CHECKPOINT",
    ]);
    await session.close();
    expect(fake.workerTerminated).toHaveBeenCalledOnce();
  });

  it("removes both .duckdb and .duckdb.wal from OPFS and propagates real deletion errors", async () => {
    const files = new Map<string, number>([
      ["mdb-dataset-audit.duckdb", 4096],
      ["mdb-dataset-audit.duckdb.wal", 1024],
    ]);
    const { removeEntry } = stubOpfs(files);
    const materialization = {
      engine: "duckdb",
      storageName: "mdb-dataset-audit.duckdb",
    } as EngineMaterialization;

    await duckdbDriver.deleteDataset(materialization);
    expect(removeEntry.mock.calls.map(([name]) => name)).toEqual([
      "mdb-dataset-audit.duckdb",
      "mdb-dataset-audit.duckdb.wal",
    ]);
    expect(files.size).toBe(0);

    // Missing files are ignored cleanly.
    await duckdbDriver.deleteDataset(materialization);

    // Real OPFS errors are propagated rather than swallowed.
    removeEntry.mockRejectedValueOnce(new DOMException("denied", "NotAllowedError"));
    await expect(duckdbDriver.deleteDataset(materialization)).rejects.toThrow("denied");
  });
});
