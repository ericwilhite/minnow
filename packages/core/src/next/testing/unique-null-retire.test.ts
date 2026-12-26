/**
 * Setting a UNIQUE-indexed column to NULL retires the row's index term across autocommit SQL,
 * batch update, explicit transactions, and ON CONFLICT DO UPDATE (PostgreSQL UNIQUE NULL semantics).
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import type { StorageBackend } from "../storage/contract.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend, INDEXEDDB_PREFIX } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimLocks } from "../storage/sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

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

async function fixture(create: () => StorageBackend): Promise<MinnowDatabase> {
  const db = await MinnowDatabase.open({ backend: create() });
  await db.execute(
    "CREATE TABLE items (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL, code INTEGER)",
  );
  await db.execute("CREATE UNIQUE INDEX items_code ON items (code)");
  await db.execute(
    "INSERT INTO items (id, amount, code) VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3)",
  );
  return db;
}

describe.each(implementations)("NULL assignment retires a UNIQUE term ($name)", ({ create }) => {
  it("autocommit SQL: after SET code = NULL, another row can take the old value", async () => {
    const db = await fixture(create);
    try {
      await db.execute("UPDATE items SET code = NULL WHERE id = 3");
      expect((await db.query("SELECT id FROM items WHERE code = 3")).rows()).toEqual([]);
      await db.execute("INSERT INTO items (id, amount, code) VALUES (9, 1, 3)");
      expect((await db.query("SELECT id, code FROM items WHERE code = 3")).rows()).toEqual([
        { id: 9, code: 3 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("autocommit batch: after update() to NULL, another row can take the old value", async () => {
    const db = await fixture(create);
    try {
      await db.update("items", [{ id: 3, code: null }]);
      await db.insert("items", [{ id: 9, amount: 1, code: 3 }]);
      expect((await db.query("SELECT id, code FROM items WHERE code = 3")).rows()).toEqual([
        { id: 9, code: 3 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("in one transaction: NULL the value, give it to another row, then change the first row again", async () => {
    const db = await fixture(create);
    try {
      await db.transaction(async (tx) => {
        await tx.execute("UPDATE items SET code = NULL WHERE id = 3");
        await tx.execute("INSERT INTO items (id, amount, code) VALUES (9, 1, 3)");
        await tx.execute("UPDATE items SET code = 30 WHERE id = 3");
      });
      expect(
        (await db.query("SELECT id, code FROM items WHERE id IN (3, 9) ORDER BY id")).rows(),
      ).toEqual([
        { id: 3, code: 30 },
        { id: 9, code: 3 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("upsert to NULL via EXCLUDED also retires the term", async () => {
    const db = await fixture(create);
    try {
      await db.execute(
        "INSERT INTO items (id, amount, code) VALUES (3, 30, NULL) ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code",
      );
      await db.execute("INSERT INTO items (id, amount, code) VALUES (9, 1, 3)");
      expect((await db.query("SELECT id FROM items WHERE code = 3")).rows()).toEqual([{ id: 9 }]);
    } finally {
      await db.close();
    }
  });
});
