import { IDBFactory } from "fake-indexeddb";
import { afterEach, expect, it, vi } from "vitest";
import { commerceEntities } from "./benchmark";
import { newDatasetRecord } from "./worker/datasets";
import { runHomeReads } from "./worker/home-reads";
import { withIndexedDbReads } from "./worker/home-indexeddb";
import { measureRead, referenceAnswer, referenceQueryDefinitions } from "./worker/reference-suite";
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

it("verifies all three raw IndexedDB queries directly and rejects indexeddb in runHomeReads", async () => {
  vi.stubGlobal("indexedDB", new IDBFactory());
  vi.stubGlobal("self", { postMessage: vi.fn() });
  await expect(runHomeReads("test", { engine: "indexeddb", size: "small" })).rejects.toThrow(
    /engine/,
  );

  const definitions = referenceQueryDefinitions(100).filter(({ id }) =>
    ["q4", "q5", "q7"].includes(id),
  );
  const tables = new Set(definitions.flatMap((query) => query.tables));
  const entities = commerceEntities
    .filter((entity) => tables.has(entity.name))
    .map((entity) =>
      entity.name === "payments" ? { ...entity, rows: (factor: number) => 600 * factor } : entity,
    );
  const record = newDatasetRecord(
    {
      scale: 0.1,
      compression: "gzip",
      targetBlockBytes: 1_048_576,
      durability: "relaxed",
      secondaryIndexes: "none",
      engines: [],
    },
    entities,
  );
  const context = { record, entities, checkCancelled: vi.fn(), report: vi.fn() };
  await withIndexedDbReads(context, async (prepare) => {
    for (const query of definitions) {
      const measurement = await measureRead(
        () => prepare(query),
        query,
        referenceAnswer(query, 0.1, entities),
        { single: true, checkCancelled: context.checkCancelled },
      );
      expect(measurement.supported).toBe(true);
      expect(measurement.verified).toBe(true);
    }
  });
  expect(await indexedDB.databases()).toEqual([]);
});

it("rejects invalid scales before starting work", async () => {
  await expect(runHomeReads("test", { engine: "minnow", size: "huge" })).rejects.toThrow(/size/);
});
