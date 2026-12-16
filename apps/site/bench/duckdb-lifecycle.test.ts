import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as arrow from "apache-arrow";
import type { DatasetRecord, EngineMaterialization } from "./protocol";

const fake = vi.hoisted(() => ({
  packageVersion: "1.32.0",
  workerCreated: vi.fn(),
  workerTerminated: vi.fn(),
  instantiate: vi.fn(),
  registerFileHandle: vi.fn(),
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
      DuckDBDataProtocol: { BROWSER_FSACCESS: 3 },
      VoidLogger: class {
        log(): void {
          // no-op
        }
      },
      selectBundle: fake.selectBundle,
      AsyncDuckDB: class {
        instantiate = fake.instantiate;
        registerFileHandle = fake.registerFileHandle;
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
  const getFileHandle = vi.fn(async (name: string, options?: { create?: boolean }) => {
    if (!files.has(name)) {
      if (options?.create === true) {
        files.set(name, 0);
      } else {
        throw new DOMException("not found", "NotFoundError");
      }
    }
    const handle = {
      name,
      getFile: async () => ({ size: files.get(name) ?? 0 }),
    };
    return handle;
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
  fake.registerFileHandle.mockResolvedValue(undefined);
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
        // Simulate DuckDB-Wasm 1.32.0's no-op removeFile() leaving a stale WAL beside the DB.
        files.set("mdb-dataset-audit.duckdb.wal", 49_152);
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
    // Stale WAL left by DuckDB 1.32.0's no-op removeFile() must be removed before measuring and reopening.
    expect(files.has("mdb-dataset-audit.duckdb.wal")).toBe(false);
    // Extension autoload and external access must be disabled on every benchmark open.
    const executedSql = fake.query.mock.calls.map(([sql]) => sql);
    expect(executedSql).toContain("SET enable_external_access = false");
    expect(executedSql).toContain("SET autoload_known_extensions = false");
    expect(executedSql).toContain("SET autoinstall_known_extensions = false");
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

  it("refuses openSession when the OPFS file is missing or 0 bytes and propagates non-NotFound errors", async () => {
    stubWorker();
    stubOpfs(new Map());
    await expect(duckdbDriver.openSession(makeRecord())).rejects.toThrow(
      /missing or empty \(0 bytes\)/i,
    );

    stubOpfs(new Map([["mdb-dataset-audit.duckdb", 0]]));
    await expect(duckdbDriver.openSession(makeRecord())).rejects.toThrow(
      /missing or empty \(0 bytes\)/i,
    );

    vi.stubGlobal("navigator", {
      storage: {
        getDirectory: async () => ({
          getFileHandle: async () => {
            throw new DOMException("Permission denied", "NotAllowedError");
          },
          removeEntry: async () => undefined,
        }),
      },
    });
    await expect(duckdbDriver.openSession(makeRecord())).rejects.toThrow(/Permission denied/);
  });

  it("uses Arrow IPC paths over 100 rows for insert, upsert, and update, and rolls back on failure", async () => {
    stubWorker();
    stubOpfs(new Map([["mdb-dataset-audit.duckdb", 8192]]));
    const session = await duckdbDriver.openWriteSession(makeRecord());
    const target = await session.createTable({
      name: "bw_arrow",
      primaryKey: "key_id",
      columns: [
        { name: "key_id", type: "number" },
        { name: "payload_num", type: "number" },
      ],
    });
    const keys = Array.from({ length: 120 }, (_, i) => i + 1);
    const values = Array.from({ length: 120 }, (_, i) => i * 2);

    fake.query.mockClear();
    fake.insertArrowFromIPCStream.mockClear();
    const runInsert = target.prepareInsert({
      rowCount: 120,
      columns: { key_id: keys, payload_num: values },
    });
    await runInsert();
    expect(fake.insertArrowFromIPCStream).toHaveBeenCalledWith(
      expect.any(Uint8Array),
      expect.objectContaining({ name: "bw_arrow", create: false }),
    );
    expect(fake.query.mock.calls.map(([sql]) => sql)).toEqual([
      "BEGIN TRANSACTION",
      "COMMIT",
      "CHECKPOINT",
    ]);

    fake.query.mockClear();
    fake.insertArrowFromIPCStream.mockClear();
    const runUpsert = target.prepareUpsert({
      rowCount: 120,
      columns: { key_id: keys, payload_num: values },
    });
    await runUpsert();
    expect(fake.insertArrowFromIPCStream).toHaveBeenCalledWith(
      expect.any(Uint8Array),
      expect.objectContaining({ name: "__duckdb_upsert_stg_1", create: true }),
    );
    const upsertSql = fake.query.mock.calls.map(([sql]) => sql);
    expect(upsertSql[0]).toBe("BEGIN TRANSACTION");
    expect(upsertSql[1]).toContain('INSERT INTO "bw_arrow"');
    expect(upsertSql[1]).toContain("ON CONFLICT");
    expect(upsertSql[2]).toBe('DROP TABLE IF EXISTS "__duckdb_upsert_stg_1"');
    expect(upsertSql[3]).toBe("COMMIT");
    expect(upsertSql[4]).toBe("CHECKPOINT");

    fake.query.mockClear();
    fake.insertArrowFromIPCStream.mockClear();
    const runUpdate = target.prepareUpdate(keys, "payload_num", values);
    await runUpdate();
    expect(fake.insertArrowFromIPCStream).toHaveBeenCalledWith(
      expect.any(Uint8Array),
      expect.objectContaining({ name: "__duckdb_update_stg_2", create: true }),
    );
    const updateSql = fake.query.mock.calls.map(([sql]) => sql);
    expect(updateSql[0]).toBe("BEGIN TRANSACTION");
    expect(updateSql[1]).toContain('UPDATE "bw_arrow" SET "payload_num"');
    expect(updateSql[2]).toBe('DROP TABLE IF EXISTS "__duckdb_update_stg_2"');
    expect(updateSql[3]).toBe("COMMIT");
    expect(updateSql[4]).toBe("CHECKPOINT");

    // A write error must issue ROLLBACK and must not COMMIT or CHECKPOINT.
    fake.query.mockClear();
    fake.insertArrowFromIPCStream.mockRejectedValueOnce(new Error("boom write"));
    const failingInsert = target.prepareInsert({
      rowCount: 120,
      columns: { key_id: keys, payload_num: values },
    });
    await expect(failingInsert()).rejects.toThrow("boom write");
    expect(fake.query.mock.calls.map(([sql]) => sql)).toEqual(["BEGIN TRANSACTION", "ROLLBACK"]);

    await session.close();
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

  it("registers the OPFS WAL file handle before open() so reopened databases stay writable", async () => {
    stubWorker();
    const files = new Map<string, number>([["mdb-dataset-audit.duckdb", 16_384]]);
    const { getFileHandle } = stubOpfs(files);
    const callOrder: string[] = [];
    fake.registerFileHandle.mockImplementationOnce(async () => {
      callOrder.push("registerFileHandle");
    });
    fake.open.mockImplementationOnce(async () => {
      callOrder.push("open");
    });

    const session = await duckdbDriver.openWriteSession(makeRecord());
    expect(getFileHandle).toHaveBeenCalledWith("mdb-dataset-audit.duckdb.wal", { create: true });
    expect(fake.registerFileHandle).toHaveBeenCalledWith(
      "opfs://mdb-dataset-audit.duckdb.wal",
      expect.objectContaining({ name: "mdb-dataset-audit.duckdb.wal" }),
      3,
      true,
    );
    expect(callOrder).toEqual(["registerFileHandle", "open"]);

    // Small SQL-direct insert (<= 100 rows) prepares and executes with CAST(? AS TIMESTAMP) inside a durable tx.
    const preparedQuery = vi.fn(async () => tableOf({}));
    const preparedClose = vi.fn(async () => undefined);
    fake.prepare.mockResolvedValueOnce({ query: preparedQuery, close: preparedClose });
    const target = await session.createTable({
      name: "bw_direct",
      primaryKey: "key_id",
      columns: [
        { name: "key_id", type: "number" },
        { name: "payload_num", type: "number" },
        { name: "payload_text", type: "string" },
        { name: "updated_at", type: "datetime" },
      ],
    });
    const ts = new Date("2026-01-02T01:00:00.000Z");
    const runDirectInsert = target.prepareInsert({
      rowCount: 1,
      columns: {
        key_id: [1],
        payload_num: [1.5],
        payload_text: ["g1-row-1"],
        updated_at: [ts],
      },
    });
    fake.query.mockClear();
    await runDirectInsert();
    expect(fake.prepare).toHaveBeenCalledWith(
      'INSERT INTO "bw_direct" ("key_id", "payload_num", "payload_text", "updated_at") VALUES (?, ?, ?, CAST(? AS TIMESTAMP))',
    );
    expect(preparedQuery).toHaveBeenCalledWith(1, 1.5, "g1-row-1", ts.toISOString());
    expect(preparedClose).toHaveBeenCalledOnce();
    expect(fake.query.mock.calls.map(([sql]) => sql)).toEqual([
      "BEGIN TRANSACTION",
      "COMMIT",
      "CHECKPOINT",
    ]);

    await session.close();
    expect(files.has("mdb-dataset-audit.duckdb.wal")).toBe(false);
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
