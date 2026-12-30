/**
 * Compaction between random writes, undone writes and reopens, against a map of the rows.
 *
 * Law (docs "Snapshots and maintenance": `compact()` changes no rows): after every step the table
 * holds exactly what was committed, by scan and by key, and `checkIntegrity()` finds nothing.
 * Compaction gives rewritten rows new row ids from the table's counter while an undone write has
 * left its live memtable behind, empty: a write after it must take ids of its own.
 *
 * Some compactions follow a transaction that indexed two or three tables at once, whose tables can
 * only flush together. Every `compact()` flushes what is in memory and recycles the log (docs,
 * storage, "Automatic maintenance & compacting storage").
 */
import { expect, it } from "vitest";
import { COMPACTION_UNDO_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const STEPS = 60;
const KEYS = 600;
const SEEDS = seedsFor("next-compaction-generated", [11, 29, 47, 83, 1_201, 7_919]);
const reach = createReach("next-compaction-generated", COMPACTION_UNDO_REACH);
const ROLLBACK = new Error("application rollback");

for (const seed of SEEDS)
  it(`keeps every row through compaction (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (below: number) => Math.floor(random() * below);
    let owner = await publicOwner({ core: new StorageCore(random() < 0.5 ? 64 : 1_024) });
    let db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const rows = new Map<number, string>();
    let version = 0;
    let undone: string | null = null;
    let rewritten = false;
    // A stream of its own, so the histories of recorded seeds stay what they were.
    const beside = mulberry32(seed ^ 0x5eed);
    const others = new Map<string, number>([
      ["u", 0],
      ["w", 0],
    ]);

    /**
     * Rows for one or both other tables, then an index on each of them and on `t`, at once. True
     * when that leaves two tables with rows in memory (`t` may have none).
     */
    const indexTogether = async (): Promise<boolean> => {
      const tables = beside() < 0.5 ? ["u"] : ["u", "w"];
      for (const table of tables) {
        const next = others.get(table) ?? 0;
        await db.insert(table, [{ id: next, k: next % 7 }]);
        others.set(table, next + 1);
      }
      await db.transaction(async (tx) => {
        for (const table of ["t", ...tables]) {
          await tx.execute(`DROP INDEX IF EXISTS ${table}_together`);
          await tx.execute(`CREATE INDEX ${table}_together ON ${table} (k, id)`);
        }
      });
      return tables.length > 1;
    };

    const absent = (from: number, count: number) =>
      Array.from({ length: count }, (_, i) => from + i).filter((id) => !rows.has(id));
    const span = () => {
      const from = int(KEYS);
      return [from, from + 1 + int(random() < 0.5 ? 8 : 200)] as const;
    };
    const inside = (from: number, to: number) =>
      [...rows.keys()].filter((id) => id >= from && id < to);
    const undo = async (kind: string, work: Promise<unknown>) => {
      await expect(work).rejects.toBe(ROLLBACK);
      undone = kind;
    };

    const steps: Record<string, () => Promise<void>> = {
      async insert() {
        const ids = absent(int(KEYS), 1 + int(random() < 0.4 ? 3 : 200));
        if (ids.length === 0) return;
        const values = ids.map((id) => ({ id, k: id % 7, v: `v${String(++version)}` }));
        if (random() < 0.4) {
          const work = db.transaction(async (tx) => {
            await tx.insert("t", values);
            throw ROLLBACK;
          });
          return undo("insert", work);
        }
        await db.insert("t", values);
        for (const row of values) rows.set(row.id, row.v);
        if (rewritten) reach.reach("inserted right after the rewrite");
        undone = null;
        rewritten = false;
      },
      async delete() {
        const [from, to] = span();
        const ids = inside(from, to);
        const sql = `DELETE FROM t WHERE id >= ${String(from)} AND id < ${String(to)}`;
        if (ids.length > 0 && random() < 0.35) {
          const work = db.transaction(async (tx) => {
            await tx.execute(sql);
            throw ROLLBACK;
          });
          return undo("delete", work);
        }
        await db.execute(sql);
        for (const id of ids) rows.delete(id);
      },
      async update() {
        const [from, to] = span();
        const ids = inside(from, to);
        const v = `u${String(++version)}`;
        const sql = `UPDATE t SET v = '${v}' WHERE id >= ${String(from)} AND id < ${String(to)}`;
        const way = ids.length === 0 ? 1 : random();
        if (way < 0.2) {
          const work = db.transaction(async (tx) => {
            await tx.execute(sql);
            throw ROLLBACK;
          });
          return undo("update", work);
        }
        if (way < 0.4) {
          await db.transaction(async (tx) => {
            await tx.execute("SAVEPOINT s");
            await tx.execute(sql);
            await tx.execute("ROLLBACK TO SAVEPOINT s");
          });
          undone = "savepoint";
          return;
        }
        await db.execute(sql);
        for (const id of ids) rows.set(id, v);
        if (ids.length > 0) undone = null;
      },
      async refused() {
        const ids = [...rows.keys()];
        if (ids.length < 2) return;
        const [a, b] = [ids[int(ids.length)], ids[int(ids.length)]];
        if (a === b) return;
        await expect(
          db.execute(`UPDATE t SET id = ${String(a)} WHERE id = ${String(b)}`),
        ).rejects.toMatchObject({ code: "MINNOW_UNIQUE_VIOLATION" });
        undone = "refused";
      },
      async compact() {
        const { maintenance } = owner.core.harness.path;
        // Flushed first or not: an undone write may be the only thing in memory, or beside rows.
        if (random() < 0.7) await owner.core.harness.path.recycleLog();
        if (random() < 0.7) await steps[["delete", "update", "insert"][int(3)] ?? "delete"]?.();
        if (beside() < 0.4 && (await indexTogether()))
          reach.reach("compacted with tables only able to flush together");
        const before = maintenance.groupsCreatedByCompaction;
        await db.compact();
        expect(await db.storageStats(), trace.join(", ")).toMatchObject({
          frozenMemtables: 0,
          logBytes: 0,
        });
        if (maintenance.groupsCreatedByCompaction === before) return;
        rewritten = true;
        if (undone === "savepoint") reach.reach("rows rewritten after a savepoint rollback");
        else if (undone === "refused") reach.reach("rows rewritten after a refused update");
        else if (undone === "insert") reach.reach("rows rewritten after an undone insert");
        else if (undone === "delete") reach.reach("rows rewritten after an undone delete");
        else if (undone === "update") reach.reach("rows rewritten after an undone update");
        // Often the next write is the insert that would reuse a rewritten row's id.
        if (random() < 0.7) await steps.insert?.();
      },
      async reopen() {
        await owner.close();
        owner = await publicOwner({ core: owner.core });
        db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
        if (rewritten) reach.reach("reopened after the rewrite");
        undone = null;
      },
    };
    const weighted = [
      ...["insert", "insert", "delete", "delete", "update", "update"],
      ...["refused", "compact", "compact", "compact", "reopen"],
    ];

    const trace: string[] = [];
    const check = async () => {
      const at = `seed ${String(seed)}: ${trace.join(", ")}`;
      const sorted = [...rows].sort(([a], [b]) => a - b);
      expect((await db.query("SELECT id, v FROM t ORDER BY id")).rows(), at).toEqual(
        sorted.map(([id, v]) => ({ id, v })),
      );
      for (const id of [int(KEYS), int(KEYS), sorted.at(-1)?.[0] ?? 0]) {
        const v = rows.get(id);
        expect((await db.query("SELECT v FROM t WHERE id = $1", [id])).rows(), at).toEqual(
          v === undefined ? [] : [{ v }],
        );
      }
      for (const [table, count] of others)
        expect((await db.query(`SELECT id FROM ${table} ORDER BY id`)).rows(), at).toEqual(
          Array.from({ length: count }, (_, id) => ({ id })),
        );
      expect(await db.checkIntegrity(), at).toMatchObject({ ok: true, issues: [] });
    };
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT)");
      await db.execute("CREATE INDEX t_k ON t (k)");
      for (const table of others.keys())
        await db.execute(`CREATE TABLE ${table} (id INTEGER PRIMARY KEY, k INTEGER)`);
      for (let step = 0; step < STEPS; step++) {
        const name = weighted[int(weighted.length)] ?? "insert";
        trace.push(name);
        await steps[name]?.();
        await check();
      }
      await steps.reopen?.();
      await check();
    } finally {
      await owner.close();
    }
  }, 60_000);

it("reached every declared state", () => {
  reach.assertReached();
});
