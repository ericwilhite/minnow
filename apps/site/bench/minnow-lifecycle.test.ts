import { describe, expect, it, vi } from "vitest";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { createMinnowDriver } from "./engines/minnow";
import type { DatasetRecord } from "./protocol";

const makeRecord = (secondaryIndexes: "none" | "foreign-keys"): DatasetRecord => ({
  id: `load-${secondaryIndexes}`,
  createdAt: new Date(0).toISOString(),
  scale: 0.1,
  totalRows: 0,
  tableRows: {},
  compression: "raw",
  targetBlockBytes: 1_048_576,
  durability: "relaxed",
  secondaryIndexes,
  engines: {},
});

describe("minnow benchmark driver lifecycle", () => {
  for (const mode of ["none", "foreign-keys"] as const) {
    it(`loads with one close + one reopen and measures storage only while closed (${mode})`, async () => {
      const store = new MemoryBackend();
      const events: string[] = [];
      let held = 0;
      const acquire = store.acquire.bind(store);
      store.acquire = async (options) => {
        const lease = await acquire(options);
        held++;
        events.push("acquire");
        const release = lease.release.bind(lease);
        let released = false;
        (lease as { release: typeof release }).release = async () => {
          if (!released) {
            released = true;
            held--;
            events.push("release");
          }
          return release();
        };
        return lease;
      };

      let opens = 0;
      let measure = 1000;
      const driver = createMinnowDriver({
        id: "minnow",
        persistence: "memory",
        openBackend: () => {
          opens++;
          return Promise.resolve(store);
        },
        storedBytes: () => {
          events.push(`measure(held=${String(held)})`);
          return Promise.resolve((measure += 500));
        },
        deleteDataset: () => Promise.resolve(),
      });

      const result = await driver.loadDataset({
        record: makeRecord(mode),
        report: () => undefined,
        checkCancelled: () => undefined,
      });

      expect(opens).toBe(2);
      expect(
        events.filter((e) => e.startsWith("measure")).every((e) => e === "measure(held=0)"),
      ).toBe(true);
      if (mode === "none") {
        expect(result.dataStoredBytes).toBe(1500);
        expect(result.storedBytes).toBe(1500);
        expect(result.indexStoredBytes).toBe(0);
      } else {
        expect(result.dataStoredBytes).toBe(1500);
        expect(result.storedBytes).toBe(2000);
        expect(result.indexStoredBytes).toBe(500);
        expect(result.indexMs).toBeGreaterThan(0);
      }
    }, 120_000);
  }

  it("forwards dataset durability to the IndexedDB backend via chooseBackend", async () => {
    vi.resetModules();
    // A functioning backend, so the session opens for real: any failure on the way (a bad
    // argument, a broken open, a driver regression) fails this test instead of being swallowed.
    const { MemoryBackend: FreshMemoryBackend } = await import("@minnowdb/core/storage/memory");
    const backend = new FreshMemoryBackend();
    const chooseBackend = vi.fn(() =>
      Promise.resolve({ kind: "indexeddb" as const, backend, opfsRefused: null }),
    );
    vi.doMock("@minnowdb/core/storage/auto", () => ({
      chooseBackend,
      deleteDatabase: vi.fn(),
    }));
    const locks = {};
    const indexedDB = {};
    vi.stubGlobal("navigator", { locks });
    vi.stubGlobal("indexedDB", indexedDB);
    try {
      const { minnowDriver } = await import("./engines/minnow");
      const session = await minnowDriver.openSession({
        ...makeRecord("none"),
        id: "durability-check",
        durability: "relaxed",
      });
      try {
        expect(session.engine).toBe("minnow");
        expect(chooseBackend).toHaveBeenCalledTimes(1);
        expect(chooseBackend).toHaveBeenCalledWith(
          "mdb-v1-minnow-durability-check",
          { navigator: { locks }, indexedDB },
          undefined,
          { indexeddb: { durability: "relaxed" } },
        );
        // The session runs on the backend chooseBackend returned.
        const statement = await session.prepare("SELECT 1 AS one");
        expect(statement.plan?.length).toBeGreaterThan(0);
        expect(await statement.execute()).toEqual([{ one: 1 }]);
      } finally {
        await session.close();
      }
    } finally {
      vi.doUnmock("@minnowdb/core/storage/auto");
      vi.unstubAllGlobals();
    }
  });
});
