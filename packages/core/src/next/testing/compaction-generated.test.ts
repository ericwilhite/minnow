/**
 * Compaction between random writes, undone writes and reopens, against a map of the rows.
 *
 * Law (docs "Snapshots and maintenance": `compact()` changes no rows): after every step the table
 * holds exactly what was committed, by scan and by key, and `checkIntegrity()` finds nothing.
 * Compaction gives rewritten rows new row ids from the table's counter while an undone write has
 * left its live memtable behind, empty: a write after it must take ids of its own.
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
        const before = maintenance.groupsCreatedByCompaction;
        await db.compact();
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
      expect(await db.checkIntegrity(), at).toMatchObject({ ok: true, issues: [] });
    };
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT)");
      await db.execute("CREATE INDEX t_k ON t (k)");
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

it("reached every undone write before a compaction that rewrote rows", () => {
  reach.assertReached();
});
