/**
 * A child whose primary key holds its reference gets the key its parent gives it, also one it had
 * before. Only a retired key that a statement sets itself is refused (docs: sql/changing-keys).
 */
import { beforeEach, describe, expect, it, vi } from "vitest";
import { KEY_FORWARDS_TABLE_ID } from "../format/built-in-tables.js";
import {
  decodeSnapshotFrameHeader,
  SNAPSHOT_FRAME_HEADER_BYTES,
  SNAPSHOT_HEADER_BYTES,
  snapshotFrameBytes,
  SnapshotKind,
  snapshotU53,
} from "../format/snapshot.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

const TRIGGERS = {
  "no trigger": [],
  "a row trigger": [
    `CREATE TRIGGER seen AFTER UPDATE ON c FOR EACH ROW BEGIN
       INSERT INTO log VALUES (NEW.r, NEW.line); END`,
  ],
} as const;
const REFERENCES = {
  "an enforced reference": "REFERENCES p (r) ON UPDATE CASCADE",
  "a reference that is not enforced": "REFERENCES p (r) NOT ENFORCED",
} as const;

let db: MinnowDatabase;
beforeEach(async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  return async () => {
    expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    await db.close();
  };
});
const run = async (...statements: readonly string[]): Promise<void> => {
  for (const sql of statements) await db.execute(sql);
};
const rows = async (sql: string): Promise<unknown[][]> => (await db.query(sql)).tuples();
const code = async (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => null,
    (error: unknown) => (error as { sqlState?: unknown }).sqlState,
  );
const swap = "UPDATE p SET r = 3 - r WHERE r IN (1, 2)";
/** Row 2 takes key 1 from row 1. With a trigger that writes p, two rows cannot swap (docs, sql/triggers.mdx). */
const handOn = "UPDATE p SET r = CASE r WHEN 1 THEN 9 ELSE 1 END WHERE r IN (1, 2)";

/** The rows of the forwards table in a snapshot, whose summary leaves them out. */
function storedForwards(bytes: Uint8Array): number {
  let table = 0;
  for (let at = SNAPSHOT_HEADER_BYTES; at < bytes.length;) {
    const { kind, payloadBytes } = decodeSnapshotFrameHeader(
      bytes.subarray(at, at + SNAPSHOT_FRAME_HEADER_BYTES),
    );
    const payload = bytes.subarray(at + SNAPSHOT_FRAME_HEADER_BYTES);
    if (kind === SnapshotKind.tableBegin) table = snapshotU53(payload, 0);
    if (kind === SnapshotKind.tableEnd && table === KEY_FORWARDS_TABLE_ID)
      return snapshotU53(payload, 0);
    at += snapshotFrameBytes(payloadBytes);
  }
  return 0;
}

for (const [triggers, statements] of Object.entries(TRIGGERS))
  for (const [reference, clause] of Object.entries(REFERENCES))
    describe(`${reference}, ${triggers}`, () => {
      beforeEach(async () => {
        await run(
          "CREATE TABLE p (r INT PRIMARY KEY)",
          `CREATE TABLE c (r INT DEFAULT 3 ${clause}, line INT, v TEXT, PRIMARY KEY (r, line))`,
          "CREATE TABLE g (n INT PRIMARY KEY, r INT, line INT, FOREIGN KEY (r, line) REFERENCES c (r, line) ON UPDATE CASCADE)",
          "CREATE TABLE log (r INT, line INT)",
          "INSERT INTO p VALUES (1), (2), (3)",
          "INSERT INTO c VALUES (1, 1, 'a')",
          "INSERT INTO g VALUES (1, 1, 1)",
          ...statements,
        );
      });

      it("each swap of two parents gives the child the key it had", async () => {
        for (let at = 2, k = 0; k < 4; k++, at = 3 - at) {
          await run(swap);
          expect(await rows("SELECT * FROM c")).toEqual([[at, 1, "a"]]);
          expect(await rows("SELECT * FROM g")).toEqual([[1, at, 1]]);
          for (const r of [1, 2]) {
            expect(await rows(`SELECT v FROM c WHERE r = ${String(r)} AND line = 1`)).toEqual([
              ["a"],
            ]);
            expect(await db.resolveKey("c", [r, 1])).toEqual([at, 1]);
          }
          // Its parent is another row's, but the key is still the old one of this row.
          const old = `(${String(3 - at)}, 1, 'b')`;
          expect(await code(db.execute(`INSERT INTO c VALUES ${old}`))).toBe("23505");
          expect(await db.checkIntegrity()).toMatchObject({ ok: true });
        }
      });

      it("a key handed to another row names that row", async () => {
        await run("INSERT INTO c VALUES (2, 1, 'b')", "UPDATE c SET r = 3 WHERE v = 'a'", swap);
        expect(await rows("SELECT v FROM c WHERE r = 1 AND line = 1")).toEqual([["b"]]);
        expect(await rows("SELECT v FROM c WHERE r = 3 AND line = 1")).toEqual([["a"]]);
      });

      it("mergeKey gives it back too, and a statement may not", async () => {
        await run("UPDATE c SET r = 3");
        expect(await code(db.execute("UPDATE c SET r = 1 WHERE r = 3"))).toBe("23505");
        await db.mergeKey("p", 3, 1);
        expect(await rows("SELECT * FROM c")).toEqual([[1, 1, "a"]]);
        expect(await db.resolveKeys("c", [[3, 1], [1, 1]])).toEqual([[1, 1], [1, 1]]); // prettier-ignore
      });

      it("a rollback leaves the old key as it was", async () => {
        await run(swap);
        await db
          .transaction(async (tx) => {
            await tx.execute(swap);
            expect(await tx.resolveKeys("c", [[1, 1], [2, 1]])).toEqual([[1, 1], [1, 1]]); // prettier-ignore
            throw new Error("undo");
          })
          .catch(() => undefined);
        expect(await db.resolveKeys("c", [[1, 1], [2, 1]])).toEqual([[2, 1], [2, 1]]); // prettier-ignore
      });
    });

it("a default that a parent's end writes is a key the row may have had", async () => {
  await run(
    "CREATE TABLE p (r INT PRIMARY KEY)",
    "CREATE TABLE c (r INT DEFAULT 3 REFERENCES p (r) ON DELETE SET DEFAULT, line INT, PRIMARY KEY (r, line))",
    "INSERT INTO p VALUES (1), (3)",
    "INSERT INTO c VALUES (3, 1)",
    "UPDATE c SET r = 1",
    "DELETE FROM p WHERE r = 1",
  );
  expect(await rows("SELECT * FROM c")).toEqual([[3, 1]]);
  expect(await db.resolveKey("c", [1, 1])).toEqual([3, 1]);
});

it("a key taken back and left in one statement leads to its row", async () => {
  await run(
    "CREATE TABLE p (r INT PRIMARY KEY)",
    "CREATE TABLE c (r INT REFERENCES p (r) ON UPDATE CASCADE, line INT, PRIMARY KEY (r, line))",
    "INSERT INTO p VALUES (1), (2)",
    "INSERT INTO c VALUES (1, 1)",
    swap,
    `CREATE TRIGGER onward AFTER UPDATE ON c FOR EACH ROW BEGIN
       UPDATE p SET r = 5 WHERE NEW.r = 1 AND r = 1; END`,
    handOn,
  );
  expect(await rows("SELECT * FROM c")).toEqual([[5, 1]]);
  expect(await db.resolveKeys("c", [[1, 1], [2, 1]])).toEqual([[5, 1], [5, 1]]); // prettier-ignore
  await run("UPDATE c SET r = 7 WHERE r = 1 AND line = 1").catch(() => undefined);
  await run("INSERT INTO p VALUES (7)", "UPDATE c SET r = 7 WHERE r = 1 AND line = 1");
  expect(await db.resolveKeys("c", [[1, 1], [2, 1], [5, 1]])).toEqual([[7, 1], [7, 1], [7, 1]]); // prettier-ignore
});

it("a key taken back and left in one statement is found by itself alone", async () => {
  // The parent's column is no primary key, so no forward of the parent leads to the child's row.
  await run(
    "CREATE TABLE p (id INT PRIMARY KEY, r INT UNIQUE)",
    "CREATE TABLE c (r INT REFERENCES p (r) ON UPDATE CASCADE, line INT, PRIMARY KEY (r, line))",
    "INSERT INTO p VALUES (1, 1), (2, 2)",
    "INSERT INTO c VALUES (1, 1)",
    swap,
    `CREATE TRIGGER onward AFTER UPDATE ON c FOR EACH ROW BEGIN
       UPDATE p SET r = 5 WHERE NEW.r = 1 AND r = 1; END`,
    handOn,
  );
  expect(await rows("SELECT * FROM c")).toEqual([[5, 1]]);
  expect(await db.resolveKeys("c", [[1, 1], [2, 1]])).toEqual([[5, 1], [5, 1]]); // prettier-ignore
});

it("a trigger body may name a key that its statement has just retired", async () => {
  await run(
    "CREATE TABLE p (r INT PRIMARY KEY)",
    "CREATE TABLE c (r INT REFERENCES p (r) ON UPDATE CASCADE, line INT, PRIMARY KEY (r, line))",
    "CREATE TABLE audit (was INT REFERENCES p (r) NOT ENFORCED, at INT)",
    "CREATE TABLE lines (r INT, line INT, FOREIGN KEY (r, line) REFERENCES c (r, line))",
    `CREATE TRIGGER moved AFTER UPDATE ON p FOR EACH ROW BEGIN
       INSERT INTO audit VALUES (OLD.r, NEW.r); END`,
    `CREATE TRIGGER moved_line AFTER UPDATE ON c FOR EACH ROW BEGIN
       INSERT INTO lines VALUES (NEW.r, NEW.line); END`,
    "INSERT INTO p VALUES (1), (2)",
    "INSERT INTO c VALUES (1, 1)",
    "UPDATE p SET r = 5 WHERE r = 1",
    "UPDATE p SET r = 6 WHERE r = 5",
  );
  expect(await rows("SELECT * FROM audit ORDER BY at")).toEqual([[6, 5], [6, 6]]); // prettier-ignore
  // Its reference moves too, so rows cannot swap their keys (docs, sql/triggers.mdx).
  await expect(run("UPDATE p SET r = 8 - r WHERE r IN (2, 6)")).rejects.toMatchObject({
    sqlState: "0A000",
  });
  expect(await rows("SELECT * FROM audit ORDER BY at")).toEqual([[6, 5], [6, 6]]); // prettier-ignore
  expect(await rows("SELECT * FROM lines")).toEqual(Array.from({ length: 2 }, () => [6, 1]));
});

it(
  "expired forwards of every kind are cleared, however often that is interrupted",
  async () => {
    let now = Date.UTC(2026, 0, 1);
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
    const start = now;
    /** Opens the database again after a crash at write `at` of `compact()`; null: after no crash. */
    const attempt = async (at: number | null) => {
      now = start;
      const options: { seed: number; killAtStep?: number } = { seed: 1 };
      const disk = new SimDisk(options);
      const backend = new SimBackend(disk);
      let store = await MinnowDatabase.open({ backend });
      for (const sql of [
        "CREATE TABLE p (r INT PRIMARY KEY)",
        "CREATE TABLE c (r INT REFERENCES p (r), line INT, PRIMARY KEY (r, line))",
        "INSERT INTO p VALUES (1), (2), (3), (8), (9)",
        "INSERT INTO c VALUES (1, 1)",
        swap,
        swap,
        "UPDATE p SET r = 4 WHERE r = 3",
        "UPDATE p SET r = 5 WHERE r = 4",
      ])
        await store.execute(sql);
      await store.mergeKey("p", 8, 9);
      const stored = storedForwards(await store.exportSnapshot());
      now += 11 * 86_400_000;
      const from = disk.steps;
      if (at !== null) options.killAtStep = from + at;
      await store.compact().catch(() => undefined);
      const writes = disk.steps - from;
      await store.close().catch(() => undefined);
      backend.restart();
      store = await MinnowDatabase.open({ backend });
      expect(await store.checkIntegrity()).toMatchObject({ ok: true });
      await store.compact();
      const left = storedForwards(await store.exportSnapshot());
      // The five changes are gone, and only the record of how many there were stays.
      expect(stored - left).toBe(FORWARDS);
      expect((await store.query("SELECT * FROM p ORDER BY r")).tuples()).toEqual([
        [1],
        [2],
        [5],
        [9],
      ]);
      expect((await store.query("SELECT * FROM c")).tuples()).toEqual([[1, 1]]);
      expect(await store.resolveKeys("p", [3, 4, 8])).toEqual([3, 4, 8]);
      await store.execute("UPDATE p SET r = 3 WHERE r = 5");
      expect(await store.resolveKey("p", 5)).toBe(3);
      expect(await store.checkIntegrity()).toMatchObject({ ok: true });
      await store.close();
      return writes;
    };
    /** (1, 1), which was given back, and (2, 1) of the child; 3, 4 and 8 of the parent. */
    const FORWARDS = 5;
    try {
      const writes = await attempt(null);
      expect(writes).toBeGreaterThan(1);
      // The clean-up comes first; then the tables are written anew, in many more writes.
      for (let at = 0; at < writes; at += at < 40 ? 1 : 41) await attempt(at);
    } finally {
      clock.mockRestore();
    }
  },
  heavyTestTimeout(60_000),
);
