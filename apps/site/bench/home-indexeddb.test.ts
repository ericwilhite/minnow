import { IDBFactory } from "fake-indexeddb";
import { afterEach, expect, it, vi } from "vitest";
import { commerceEntities } from "./benchmark";
import { newDatasetRecord } from "./worker/datasets";
import { runHomeReads } from "./worker/home-reads";
import { withIndexedDbReads } from "./worker/home-indexeddb";
import { referenceQueryDefinitions } from "./worker/reference-suite";
import { indexedDbRequest, indexedDbTransactionDone } from "./worker/support";

afterEach(() => vi.unstubAllGlobals());

function fixture() {
  vi.stubGlobal("indexedDB", new IDBFactory());
  const entities = commerceEntities.filter((entity) =>
    ["products", "order_items"].includes(entity.name),
  );
  const record = newDatasetRecord(
    {
      scale: 0.1,
      compression: "gzip",
      targetBlockBytes: 1048576,
      durability: "relaxed",
      secondaryIndexes: "none",
      engines: [],
    },
    entities,
  );
  return { record, entities, checkCancelled: vi.fn(), report: vi.fn() };
}

it("reads real object stores again for each execution, then removes the copy", async () => {
  const context = fixture();
  const sales = referenceQueryDefinitions(100).find((query) => query.id === "q5");
  if (!sales) throw new Error("Missing net sales query");
  await withIndexedDbReads(context, async (prepare) => {
    const query = await prepare(sales);
    expect(await query.execute()).toHaveLength(5);
    const [copy] = await indexedDB.databases();
    if (!copy?.name) throw new Error("Missing temporary database");
    const db = await indexedDbRequest(indexedDB.open(copy.name));
    try {
      const write = db.transaction("order_items", "readwrite");
      write.objectStore("order_items").clear();
      await indexedDbTransactionDone(write);
    } finally {
      db.close();
    }
    expect(await query.execute()).toEqual([]);
    await query.close();
  });
  expect(await indexedDB.databases()).toEqual([]);
});

it("deletes a partially loaded IndexedDB copy on cancellation", async () => {
  const context = fixture();
  context.checkCancelled
    .mockImplementationOnce(() => undefined)
    .mockImplementation(() => {
      throw new Error("stopped loading");
    });
  await expect(withIndexedDbReads(context, vi.fn())).rejects.toThrow("stopped loading");
  expect(await indexedDB.databases()).toEqual([]);
});

it("runs the small comparison once and verifies all three raw IndexedDB queries", async () => {
  vi.stubGlobal("indexedDB", new IDBFactory());
  vi.stubGlobal("self", { postMessage: vi.fn() });
  const result = await runHomeReads("test", { engine: "indexeddb", size: "small" });
  expect(result.rows).toBe(50_000);
  expect(result.samples).toBe(1);
  expect(result.queries.map(({ id, sql, verified }) => [id, sql, verified])).toEqual([
    ["q4", null, true],
    ["q5", null, true],
    ["q7", null, true],
  ]);
  expect(await indexedDB.databases()).toEqual([]);
});

it("rejects invalid scales before starting work", async () => {
  await expect(runHomeReads("test", { engine: "indexeddb", size: "huge" })).rejects.toThrow(/size/);
});
