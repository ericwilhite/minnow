/**
 * An error thrown by the app's own listener.
 *
 * Law (docs/extensions/live-queries.mdx, "Creating a live query"): it is reported as the browser
 * reports an error in an event listener (`reportError`), and every other listener still runs.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

afterEach(() => {
  vi.unstubAllGlobals();
});

it("reports what a live query's subscriber throws, and updates the others", async () => {
  const reported: unknown[] = [];
  vi.stubGlobal("reportError", (error: unknown) => reported.push(error));
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY)");
    const live = db.liveQuery<{ id: number }>("SELECT id FROM t ORDER BY id");
    const thrown: Error[] = [];
    const seen: number[] = [];
    live.subscribe(() => {
      const error = new Error(`update ${String(thrown.length)}`);
      thrown.push(error);
      throw error;
    });
    live.subscribe(() => seen.push(live.getSnapshot().rows.length));
    await vi.waitFor(() => {
      expect(live.getSnapshot().status).toBe("ready");
    });
    await db.execute("INSERT INTO t VALUES (1)");
    await vi.waitFor(() => {
      expect(seen.at(-1)).toBe(1);
    });
    await db.execute("INSERT INTO t VALUES (2)");
    await vi.waitFor(() => {
      expect(seen.at(-1)).toBe(2);
    });
    expect(thrown.length).toBe(seen.length);
    expect(reported).toEqual(thrown);
    await live.close();
  } finally {
    await db.close();
  }
});

it("reports what a status listener throws, and tells the others", async () => {
  const reported: unknown[] = [];
  vi.stubGlobal("reportError", (error: unknown) => reported.push(error));
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  const seen: string[] = [];
  const error = new Error("status listener");
  db.onStatusChange(() => {
    throw error;
  });
  db.onStatusChange((status) => seen.push(status));
  await db.close();
  expect(seen).toEqual(["closed"]);
  expect(reported).toEqual([error]);
});

it("raises an uncaught exception where there is no reportError", async () => {
  vi.stubGlobal("reportError", undefined);
  const uncaught = new Promise<unknown>((resolve) => {
    const others = process.listeners("uncaughtException");
    process.removeAllListeners("uncaughtException");
    process.once("uncaughtException", (error) => {
      for (const listener of others) process.on("uncaughtException", listener);
      resolve(error);
    });
  });
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  const error = new Error("status listener");
  db.onStatusChange(() => {
    throw error;
  });
  await db.close();
  expect(await uncaught).toBe(error);
});
