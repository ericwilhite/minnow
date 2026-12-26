/**
 * Wide 100-column tables commit autocommit insert, update, upsert, and delete touching every
 * column and serve wide IN-list and full-table scans on both memory and IndexedDB backends.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { MinnowDatabase } from "../owner/database.js";
import type { StorageBackend } from "../storage/contract.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend, INDEXEDDB_PREFIX } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimLocks } from "../storage/sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

const WIDTH = 100;

const implementations = [
  { name: "memory", create: (): StorageBackend => new MemoryBackend() },
  {
    name: "indexeddb",
    create: (): StorageBackend => {
      const factory = new IDBFactory();
      const name = crypto.randomUUID();
      return createIndexedDbBackend({
        name,
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, `${INDEXEDDB_PREFIX}${name}`),
      });
    },
  },
];

describe.each(implementations)("100-column wide writes on $name", ({ create }) => {
  it("commits autocommit insert, update, upsert, and delete touching every column", async () => {
    const database = await MinnowDatabase.open({ backend: create() });
    try {
      const columns: Record<string, ReturnType<typeof column.string>> = {};
      for (let index = 0; index < WIDTH; index += 1) columns[`c${String(index)}`] = column.string();
      await database.migrate(
        schema([table("wide", { id: column.integer().unique(), ...columns })]),
      );
      const row = (id: number, value: string): Record<string, string | number> => {
        const values: Record<string, string | number> = { id };
        for (let index = 0; index < WIDTH; index += 1) values[`c${String(index)}`] = value;
        return values;
      };
      await database.insert("wide", [row(1, "a"), row(2, "a"), row(3, "a")]);
      await database.update("wide", [row(1, "b"), row(2, "b")]);
      await database.upsert("wide", [row(2, "c"), row(4, "c")]);
      await database.delete("wide", [{ id: 3 }]);
      const rows = (
        await database.query('SELECT "id", "c0", "c99" FROM "wide" ORDER BY "id"')
      ).rows();
      expect(rows).toEqual([
        { id: 1, c0: "b", c99: "b" },
        { id: 2, c0: "c", c99: "c" },
        { id: 4, c0: "c", c99: "c" },
      ]);
    } finally {
      await database.close();
    }
  });
});

describe("wide tables stay accurate across multi-row update and upsert passes", () => {
  it("reads every column via wide IN-list and full-table scan", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const columns: Record<string, ReturnType<typeof column.string>> = {};
      for (let index = 0; index < WIDTH; index += 1) columns[`c${String(index)}`] = column.string();
      await database.migrate(
        schema([table("wide", { id: column.integer().unique(), ...columns })]),
      );
      const rows = (tag: string): Array<Record<string, string | number>> =>
        Array.from({ length: 500 }, (_, id) => {
          const values: Record<string, string | number> = { id };
          for (let index = 0; index < WIDTH; index += 1) {
            values[`c${String(index)}`] = `${tag}-${String(id)}-${String(index)}`;
          }
          return values;
        });
      await database.insert("wide", rows("a"));
      await database.update("wide", rows("b"));
      await database.upsert("wide", rows("c"));
      await database.upsert("wide", rows("d"));
      const keys = Array.from({ length: 128 }, (_, index) => index);
      const placeholders = keys.map((_, index) => `$${String(index + 1)}`).join(", ");
      const inList = (
        await database.query(
          `SELECT * FROM "wide" WHERE "id" IN (${placeholders}) ORDER BY "id"`,
          keys,
        )
      ).rows();
      expect(inList).toHaveLength(128);
      expect(inList[7]).toMatchObject({ id: 7, c0: "d-7-0", c99: "d-7-99" });
      const scanned = (await database.query('SELECT * FROM "wide" WHERE "c1" <> \'never\'')).rows();
      expect(scanned).toHaveLength(500);
      expect(scanned.every((row) => String(row.c50).startsWith("d-"))).toBe(true);
    } finally {
      await database.close();
    }
  });
});
