/**
 * `checkIntegrity()` through a public client: it ends with the client that asked for it, however
 * many checks wait behind each other, and whether or not the browser says how much room is left.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { MinnowDatabase } from "../owner/database.js";
import { ClientClosedError } from "../owner/errors.js";
import type { StorageBackend } from "../storage/contract.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { ROOM_ANSWER_MS } from "../write/index-check.js";
import { StreamingRangeCursor } from "../write/range-cursor.js";

vi.setConfig({ testTimeout: 60_000 });

const ROWS = 6_000;
/** Checks asked for at once: one runs, the others wait for it. */
const CHECKS = 5;

async function filled(backend: StorageBackend): Promise<MinnowDatabase> {
  const open = () => MinnowDatabase.open({ backend, memoryLimitBytes: 32 * 1024 * 1024 });
  const db = await open();
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT)");
  // The hash comes first, so that rows and index disagree on the order and the check must sort.
  await db.execute(
    `INSERT INTO t SELECT g, md5(g::text) || repeat('x', 992) FROM generate_series(1, ${String(ROWS)}) s(g)`,
  );
  await db.execute("CREATE INDEX t_k ON t (k)");
  // A sort takes only memory that is free at once: no work may be left that holds some of it.
  await db.compact();
  await db.close();
  return await open();
}

/** Counts the steps that index scans take. */
function countSteps(): { count: number } {
  const steps = { count: 0 };
  const nextWithKeys = Reflect.get(StreamingRangeCursor.prototype, "nextWithKeys");
  vi.spyOn(StreamingRangeCursor.prototype, "nextWithKeys").mockImplementation(function (
    this: StreamingRangeCursor,
    out,
    keys,
  ) {
    steps.count++;
    return nextWithKeys.call(this, out, keys);
  });
  return steps;
}

const turn = () => new Promise((resolve) => setImmediate(resolve));
const errorOf = (ended: Promise<unknown>) =>
  ended.then(
    () => "it reported",
    (error: unknown) => error,
  );

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("a client's integrity checks", () => {
  it("end when it closes, running or queued, and read no more", async () => {
    const db = await filled(new MemoryBackend());
    const steps = countSteps();
    expect((await db.checkIntegrity()).ok).toBe(true);
    const whole = steps.count;
    expect(whole).toBeGreaterThan(10);

    steps.count = 0;
    const checks = Array.from({ length: CHECKS }, () => errorOf(db.checkIntegrity()));
    while (steps.count === 0) await turn();
    const closing = db.close();
    for (const error of await Promise.all(checks)) expect(error).toBeInstanceOf(ClientClosedError);
    await closing;
    // Less than one check of the five reads, let alone those that waited for it.
    expect(steps.count).toBeLessThan(whole);
    const atClose = steps.count;
    for (let i = 0; i < 20; i++) await turn();
    expect(steps.count).toBe(atClose);
    expect(await errorOf(db.checkIntegrity())).toBeInstanceOf(ClientClosedError);
  });

  const browsers: Record<string, () => StorageBackend> = {
    OPFS: () =>
      createOpfsBackend({
        name: "integrity",
        locks: new SimLocks(),
        directory: new MemoryOpfs().root,
      }),
    IndexedDB: () => {
      const disk = new SimDisk();
      return createIndexedDbBackend({
        name: "integrity",
        locks: new SimLocks(),
        database: () => simIndexedDb(disk),
      });
    },
  };
  describe.each(Object.entries(browsers))("on %s, where the estimate never comes", (_, make) => {
    /** `navigator.storage.estimate()` never settles; `asked` counts its calls. */
    const stall = () => {
      const asked = { count: 0 };
      vi.stubGlobal("navigator", {
        storage: {
          estimate: () => {
            asked.count++;
            return new Promise<never>(() => undefined);
          },
        },
      });
      return asked;
    };

    it("still report", async () => {
      const db = await filled(make());
      const asked = stall();
      const report = await db.checkIntegrity();
      expect(report).toMatchObject({ ok: true, corruptIndexes: [] });
      expect(asked.count).toBe(1);
      await db.close();
    });

    it("end by their signal, and with the client", async () => {
      const db = await filled(make());
      const asked = stall();
      const { setTimeout: real } = globalThis;
      // The second it may wait never passes here: only what stops the check can end it.
      vi.spyOn(globalThis, "setTimeout").mockImplementation(((work: () => void, ms?: number) =>
        ms === ROOM_ANSWER_MS ? 0 : real(work, ms)) as typeof setTimeout);
      const controller = new AbortController();
      const reason = new Error("test: enough");
      const cancelled = errorOf(db.checkIntegrity({ signal: controller.signal }));
      while (asked.count === 0) await turn();
      controller.abort(reason);
      expect(await cancelled).toBe(reason);

      const checks = Array.from({ length: CHECKS }, () => errorOf(db.checkIntegrity()));
      while (asked.count === 1) await turn();
      const closing = db.close();
      for (const error of await Promise.all(checks))
        expect(error).toBeInstanceOf(ClientClosedError);
      await closing;
    });
  });
});
