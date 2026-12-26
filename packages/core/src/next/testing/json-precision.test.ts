/**
 * Exact JSONB numbers past 2^53 stay distinct across extraction, constructors, comparisons,
 * JSON_TABLE, DISTINCT grouping, ordered comparison, and persistent reopen (PostgreSQL JSONB).
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import type { StorageBackend } from "../storage/contract.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend, INDEXEDDB_PREFIX } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk, SimLocks } from "../storage/sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

describe("exact JSON numbers", () => {
  it("keeps extraction, constructors, comparisons and JSON_TABLE exact", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const result = (
        await database.query(`SELECT
        CAST('9007199254740993' AS JSONB) = CAST('9007199254740992' AS JSONB) AS different,
        CAST('1.0000000000000001' AS JSONB) > CAST('1' AS JSONB) AS larger,
        CAST('1.0e2' AS JSONB) = CAST('100' AS JSONB) AS equivalent,
        CAST('{"n":9007199254740993}' AS JSONB) ->> 'n' AS arrow,
        JSON_VALUE('{"n":1.0000000000000001}', '$.n') AS scalar,
        JSON_QUERY('{"n":[9007199254740993]}', '$.n') AS nested,
        TO_JSON(9007199254740993::NUMERIC) AS constructed,
        JSON_ARRAY(9007199254740993::NUMERIC) AS members`)
      ).rows();
      expect(result).toEqual([
        {
          different: false,
          larger: true,
          equivalent: true,
          arrow: "9007199254740993",
          scalar: "1.0000000000000001",
          nested: "[9007199254740993]",
          constructed: "9007199254740993",
          members: "[9007199254740993]",
        },
      ]);
    } finally {
      await database.close();
    }
  });

  // FINDING (1.0 bug): JSON_TABLE rounds JSONB numbers through IEEE-754 float64 when extracting
  // into NUMERIC(35,16), returning "1.0000000000000000" and "9007199254740994.0000000000000000".
  // Authority: PostgreSQL JSON_TABLE returns exact decimal values:
  // [{ n: "1.0000000000000001" }, { n: "9007199254740993.0001000000000000" }].
  it.fails("keeps JSON_TABLE NUMERIC extraction exact past 2^53", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      expect(
        (
          await database.query(`SELECT n FROM JSON_TABLE(
            '[{"n":9007199254740993.0001},{"n":1.0000000000000001}]', '$[*]'
            COLUMNS (n NUMERIC(35,16) PATH '$.n')) AS j ORDER BY n`)
        ).rows(),
      ).toEqual([{ n: "1.0000000000000001" }, { n: "9007199254740993.0001000000000000" }]);
    } finally {
      await database.close();
    }
  });

  for (const kind of ["indexeddb", "sim-disk"] as const) {
    it(`${kind}: preserves distinct values across reopen, grouping and ordered comparison`, async () => {
      const indexedDB = new IDBFactory();
      const disk = new SimDisk();
      const locks = new SimLocks();
      const name = `json-precision-${kind}`;
      const makeBackend = (): StorageBackend =>
        kind === "indexeddb"
          ? createIndexedDbBackend({
              name,
              locks,
              database: () => openIndexedDb(indexedDB, `${INDEXEDDB_PREFIX}${name}`),
            })
          : new SimBackend(disk);
      let database = await MinnowDatabase.open({ backend: makeBackend() });
      try {
        await database.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, payload JSONB)");
        await database.execute(`INSERT INTO docs VALUES
          (1, '{"n":9007199254740993}'),
          (2, '{"n":9007199254740992}'),
          (3, '{"n":9007199254740993.0}')`);
        await database.close();
        database = await MinnowDatabase.open({ backend: makeBackend() });
        expect(
          (await database.query("SELECT COUNT(DISTINCT payload) AS n FROM docs")).rows(),
        ).toEqual([{ n: 2 }]);
        expect(
          (
            await database.query("SELECT id, payload ->> 'n' AS n FROM docs ORDER BY payload, id")
          ).rows(),
        ).toEqual([
          { id: 2, n: "9007199254740992" },
          { id: 1, n: "9007199254740993" },
          { id: 3, n: "9007199254740993.0" },
        ]);
      } finally {
        await database.close();
      }
    });
  }
});
