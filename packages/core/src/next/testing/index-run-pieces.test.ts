/**
 * Index runs written in continuation pieces (write/runs.ts): piece-level correctness, from the
 * independent review of #80.
 *
 * 1. A rollback to a savepoint truncates a staged memtable whose run of wide keys was written in
 *    pieces, and the truncated rows hold the lowest keys: the first piece filters to nothing
 *    (engine.ts #truncateStaged `continued`), a path no generated history reaches.
 * 2. One popular 2 KB key over thousands of rows (a split inside one key's entries), then deletes
 *    and updates whose tombstones sit in newer runs, with merges off and then on.
 * 3. Foreign keys to a parent's unique 2 KB key whose run is in pieces.
 */
import { expect, it } from "vitest";
import type { RunRef } from "../format/manifest.js";
import { need } from "../write/bytes.js";
import { batch, ints, rules, texts } from "../write/test-support.js";
import { oracleRows, type NextRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const PAD = "k".repeat(1994);
const valuesOf = (result: unknown): unknown[][] =>
  oracleRows(result as NextRows).map((row) => Object.values(row));

function lists(core: StorageCore, table: string, name: string) {
  const path = core.harness.path;
  const def = need(path.catalog.tableByName(table));
  const index = need(def.indexes.find((candidate) => candidate.name === name));
  const view = path.pin();
  try {
    const t = view.internalTable(def.id).tableView;
    return {
      durable: [...(t.runs.get(index.id) ?? [])],
      staged: t.memtables.map((m) => [...(m.staged?.runs.get(index.id) ?? [])]),
      published: t.memtables.map((m) => [...(m.published?.runs.get(index.id) ?? [])]),
    };
  } finally {
    view.release();
  }
}

/** Every list: a continuation follows a piece of its own level (format/manifest.ts RunRef). */
function wellFormed(all: RunRef[][], label: string): void {
  for (const list of all)
    for (const [k, ref] of list.entries())
      if (ref.continues === true) {
        expect(k, `${label}: a continuation is never first in its list`).toBeGreaterThan(0);
        expect(need(list[k - 1]).level, `${label}: continuation level`).toBe(ref.level);
      }
}

async function stateOf(core: StorageCore, sql: string, params: unknown[]): Promise<unknown> {
  try {
    await core.execute(sql, params as never);
    return null;
  } catch (error) {
    return (error as { sqlState?: string }).sqlState ?? (error as Error).message;
  }
}

for (const mode of ["off", "auto"] as const)
  it(`a rollback to a savepoint empties a staged run's first piece (merges ${mode})`, async () => {
    const core = new StorageCore(2048, { merges: mode === "off" ? { mode: "off" } : { fanIn: 2 } });
    await core.open();
    try {
      await core.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT)");
      await core.execute("CREATE UNIQUE INDEX t_k ON t (k)");
      // Keys fall as ids rise: the rows a rollback drops hold the lowest keys.
      const keyOf = (id: number) => String(900000 - id) + PAD;
      const model = new Map<number, string>();
      await core.execute(
        "INSERT INTO t SELECT g, (900000 - g)::text || $1 FROM generate_series(1, 1000) AS s(g)",
        [PAD],
      );
      for (let id = 1; id <= 1000; id++) model.set(id, keyOf(id));
      await core.harness.path.quiesce();
      const path = core.harness.path;
      const t = need(path.catalog.tableByName("t")).id;
      const before = { ...path.maintenance };
      const tx = await path.begin();
      const insert = async (from: number, to: number) => {
        const s = tx.statement({ rules });
        for (let at = from; at <= to; at += 200) {
          const ids = Array.from({ length: Math.min(200, to - at + 1) }, (_, k) => at + k);
          await s.table(t).insert(batch(ints(ids), texts(ids.map(keyOf))), null);
        }
        await s.end();
      };
      // Memtables freeze at 1,100-1,200 of these rows (bytes): rows 1,201..2,300+ make one staged
      // memtable, whose run is two pieces (656 + the rest, lowest keys = highest ids first). The
      // savepoint after 1,400 truncates every row of the first piece.
      await insert(1001, 1400);
      const savepoint = tx.savepoint();
      await insert(1401, 5000);
      expect(path.maintenance.stages, "the transaction staged").toBeGreaterThan(before.stages);
      tx.rollbackTo(savepoint);
      await insert(6001, 6050);
      const receipt = await tx.commit(null);
      await receipt.durable;
      for (let id = 1001; id <= 1400; id++) model.set(id, keyOf(id));
      for (let id = 6001; id <= 6050; id++) model.set(id, keyOf(id));
      expect(path.maintenance.stagedTruncations, "a staged memtable was truncated").toBeGreaterThan(
        before.stagedTruncations,
      );
      const after = lists(core, "t", "t_k");
      wellFormed([after.durable, ...after.staged, ...after.published], "after commit");
      const pieces = after.staged.flat();
      // The kept run starts with a piece that was a continuation before the truncation.
      expect(pieces.length).toBeGreaterThan(0);
      expect(
        need(pieces[0]).continues,
        "the kept run's first piece is a first piece",
      ).toBeUndefined();
      expect(
        pieces.reduce((n, r) => n + r.entryCount, 0),
        "kept entries",
      ).toBe(200);
      console.info(
        `[review80 truncation ${mode}] staged pieces=${pieces.map((r) => (r.continues === true ? "c" : "f") + String(r.entryCount)).join(",")} continues=${String(pieces.filter((r) => r.continues === true).length)} truncations=${String(path.maintenance.stagedTruncations - before.stagedTruncations)}`,
      );
      const check = async (when: string) => {
        const rows = valuesOf(await core.execute("SELECT id, k FROM t ORDER BY id"));
        expect(rows.length, `${when}: rows`).toBe(model.size);
        for (const row of rows)
          expect(row[1] === model.get(Number(row[0])), `${when}: row ${String(row[0])}`).toBe(true);
        for (const [id, k] of model)
          if (id % 3 === 0 || id > 1300) {
            const got = valuesOf(await core.execute("SELECT id FROM t WHERE k = $1", [k]));
            expect(
              got.map((r) => Number(r[0])),
              `${when}: probe ${String(id)}`,
            ).toEqual([id]);
          }
        // Rolled-back keys are absent from the index; their keys can be inserted.
        for (const id of [1401, 1700, 2000, 2300, 4000])
          expect(
            valuesOf(await core.execute("SELECT id FROM t WHERE k = $1", [keyOf(id)])),
            `${when}: rolled back ${String(id)} absent`,
          ).toEqual([]);
        // Kept keys stay unique, at both ends and inside.
        let attempt = 0;
        for (const id of [1, 1000, 1001, 1300, 1399, 1400, 6001, 6050]) {
          attempt += 1;
          expect(
            await stateOf(core, "INSERT INTO t VALUES ($1, $2)", [
              8_000_000 + attempt + (when === "reopened" ? 100 : 0),
              keyOf(id),
            ]),
            `${when}: duplicate of ${String(id)}`,
          ).toBe("23505");
        }
        const sorted = [...model].sort((x, y) => (x[1] < y[1] ? -1 : x[1] > y[1] ? 1 : 0));
        for (const at of [0, 1, 50, 640, 641, 700, 1200, sorted.length - 30]) {
          const got = valuesOf(
            await core.execute("SELECT id FROM t WHERE k >= $1 ORDER BY k LIMIT 30", [
              need(sorted[at])[1],
            ]),
          );
          expect(
            got.map((r) => Number(r[0])),
            `${when}: range from ${String(at)}`,
          ).toEqual(sorted.slice(at, at + 30).map((e) => e[0]));
        }
      };
      await check("committed");
      await path.quiesce();
      const folded = lists(core, "t", "t_k");
      wellFormed([folded.durable, ...folded.staged, ...folded.published], "folded");
      expect(path.maintenance.mergeFailures, String(path.maintenance.lastMergeFailure)).toBe(0);
      await check("folded");
      await core.harness.space.audit();
      await core.reopen();
      await check("reopened");
      await core.harness.space.audit();
      // A rolled-back key is insertable, and a one-byte row.
      await core.execute("INSERT INTO t VALUES (7000000, $1)", [keyOf(2500)]);
      await core.execute("INSERT INTO t VALUES (7000001, 'z')");
      expect(valuesOf(await core.execute("SELECT id FROM t WHERE k = $1", [keyOf(2500)]))).toEqual([
        [7000000],
      ]);
    } finally {
      await core.close().catch(() => undefined);
    }
  }, 600_000);

it("one popular 2 KB key spans pieces; tombstones in newer runs mask puts in older pieces", async () => {
  for (const mode of ["off", "auto"] as const) {
    const core = new StorageCore(8192, {
      merges: mode === "off" ? { mode: "off" } : { fanIn: 2 },
    });
    await core.open();
    try {
      await core.execute("CREATE TABLE p (id INT PRIMARY KEY, k TEXT)");
      await core.execute("CREATE INDEX p_k ON p (k)");
      const hot = "hot" + PAD;
      const cold = (id: number) => String(id % 3) + "cold" + PAD;
      const model = new Map<number, string>();
      // 6,000 rows of one key, then 2,000 of three others, in one memtable each.
      await core.execute(
        "INSERT INTO p SELECT g, 'hot' || $1 FROM generate_series(1, 6000) AS s(g)",
        [PAD],
      );
      for (let id = 1; id <= 6000; id++) model.set(id, hot);
      await core.harness.path.quiesce();
      const first = lists(core, "p", "p_k").durable;
      const split = first.filter((ref) => ref.continues === true).length;
      expect(split, "the popular key's run is in pieces").toBeGreaterThan(0);
      // Pieces split inside the key: equal bounds.
      if (mode === "off") expect(first.every((ref) => ref.level === 0)).toBe(true);
      await core.execute(
        "INSERT INTO p SELECT g, (g % 3)::text || 'cold' || $1 FROM generate_series(6001, 8000) AS s(g)",
        [PAD],
      );
      for (let id = 6001; id <= 8000; id++) model.set(id, cold(id));
      await core.harness.path.quiesce();
      // Deletes and updates: tombstones in a newer run, for puts spread over every older piece.
      await core.execute("DELETE FROM p WHERE id % 4 = 0");
      for (const id of [...model.keys()]) if (id % 4 === 0) model.delete(id);
      await core.harness.path.quiesce();
      await core.execute(
        "UPDATE p SET k = (id % 3)::text || 'cold' || $1 WHERE id % 9 = 1 AND id <= 6000",
        [PAD],
      );
      for (const id of model.keys()) if (id % 9 === 1 && id <= 6000) model.set(id, cold(id));
      // Updated back: a put in the newest run for a row whose older put was tombstoned.
      await core.execute("UPDATE p SET k = 'hot' || $1 WHERE id % 27 = 1 AND id <= 6000", [PAD]);
      for (const id of model.keys()) if (id % 27 === 1 && id <= 6000) model.set(id, hot);
      await core.harness.path.quiesce();
      const all = lists(core, "p", "p_k");
      wellFormed([all.durable], `popular ${mode}`);
      console.info(
        `[review80 popular ${mode}] durable runs=${String(all.durable.length)} continues=${String(all.durable.filter((r) => r.continues === true).length)} levels=${all.durable.map((r) => r.level).join("")}`,
      );
      expect(core.harness.path.maintenance.mergeFailures).toBe(0);
      const check = async (when: string) => {
        for (const key of [hot, cold(0), cold(1), cold(2)]) {
          const want = [...model]
            .filter((e) => e[1] === key)
            .map((e) => e[0])
            .sort((x, y) => x - y);
          const got = valuesOf(
            await core.execute("SELECT id FROM p WHERE k = $1 ORDER BY id", [key]),
          );
          expect(
            got.map((r) => Number(r[0])),
            `${when}: ${key.slice(0, 6)}`,
          ).toEqual(want);
          const counted = valuesOf(
            await core.execute("SELECT count(*) FROM p WHERE k = $1", [key]),
          );
          expect(Number(counted[0]?.[0]), `${when}: count ${key.slice(0, 6)}`).toBe(want.length);
        }
        const total = valuesOf(await core.execute("SELECT count(*) FROM p"));
        expect(Number(total[0]?.[0])).toBe(model.size);
      };
      await check("written");
      await core.harness.space.audit();
      await core.reopen();
      await check("reopened");
      await core.harness.space.audit();
    } finally {
      await core.close().catch(() => undefined);
    }
  }
}, 600_000);

it("foreign keys to a parent's unique 2 KB key whose run is in pieces", async () => {
  const core = new StorageCore(4096, { merges: { fanIn: 2 } });
  await core.open();
  try {
    await core.execute("CREATE TABLE parent (id INT PRIMARY KEY, k TEXT UNIQUE)");
    await core.execute("CREATE TABLE child (id INT PRIMARY KEY, pk TEXT REFERENCES parent (k))");
    const keyOf = (id: number) => String(100000 + id) + PAD;
    await core.execute(
      "INSERT INTO parent SELECT g, (100000 + g)::text || $1 FROM generate_series(1, 4000) AS s(g)",
      [PAD],
    );
    await core.harness.path.quiesce();
    const runs = lists(
      core,
      "parent",
      need(
        need(core.harness.path.catalog.tableByName("parent")).indexes.find(
          (i) => i.unique && i.role !== "primary",
        ),
      ).name,
    ).durable;
    expect(
      runs.filter((r) => r.continues === true).length,
      "parent key run in pieces",
    ).toBeGreaterThan(0);
    // Children referencing every 13th parent and both ends.
    const refs = [1, 4000, ...Array.from({ length: 300 }, (_, k) => 1 + k * 13)];
    let id = 0;
    for (const p of refs) {
      id += 1;
      expect(
        await stateOf(core, "INSERT INTO child VALUES ($1, $2)", [id, keyOf(p)]),
        `child of ${String(p)}`,
      ).toBe(null);
    }
    // A missing parent key, between pieces' keys and past the last.
    for (const missing of [keyOf(0), keyOf(4001), String(100000 + 2000) + PAD + "x"]) {
      id += 1;
      expect(
        await stateOf(core, "INSERT INTO child VALUES ($1, $2)", [id, missing]),
        "missing parent",
      ).toBe("23503");
    }
    await core.harness.path.quiesce();
    // A referenced parent cannot go; an unreferenced one can.
    expect(await stateOf(core, "DELETE FROM parent WHERE id = 14", []), "referenced parent").toBe(
      "23503",
    );
    expect(await stateOf(core, "DELETE FROM parent WHERE id = 15", []), "unreferenced parent").toBe(
      null,
    );
    id += 1;
    expect(
      await stateOf(core, "INSERT INTO child VALUES ($1, $2)", [id, keyOf(15)]),
      "deleted parent",
    ).toBe("23503");
    await core.reopen();
    expect(
      await stateOf(core, "DELETE FROM parent WHERE id = 4000", []),
      "referenced parent after reopen",
    ).toBe("23503");
    id += 1;
    expect(
      await stateOf(core, "INSERT INTO child VALUES ($1, $2)", [id, keyOf(3999)]),
      "after reopen",
    ).toBe(null);
    await core.harness.space.audit();
  } finally {
    await core.close().catch(() => undefined);
  }
}, 600_000);

it("an encoding-2 run (one key past 2 KiB) whose inline 2 KB fences fill splits and reads back", async () => {
  // Encoding 2 is chosen per delta when any key passes 2 KiB (engine.ts encodeDelta); its fences
  // hold key pointers, which inline every key of at most 2 KiB (runs.ts #describeKey). The PR's
  // generator gives every key of a case one width, so it never builds this mixed run.
  for (const mode of ["off", "auto"] as const) {
    const core = new StorageCore(4096, { merges: mode === "off" ? { mode: "off" } : { fanIn: 2 } });
    await core.open();
    try {
      await core.execute("CREATE TABLE m (id INT PRIMARY KEY, k TEXT)");
      await core.execute("CREATE UNIQUE INDEX m_k ON m (k)");
      const keyOf = (id: number) => String(100000 + id) + (id % 500 === 0 ? "w".repeat(3000) : PAD);
      const model = new Map<number, string>();
      for (let k = 0; k < 8; k++) {
        const from = 1 + k * 500,
          to = 500 + k * 500;
        await core.execute(
          `INSERT INTO m SELECT g, (100000 + g)::text || CASE WHEN g % 500 = 0 THEN $2 ELSE $1 END FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`,
          [PAD, "w".repeat(3000)],
        );
        for (let id = from; id <= to; id++) model.set(id, keyOf(id));
      }
      await core.harness.path.quiesce();
      const { durable } = lists(core, "m", "m_k");
      wellFormed([durable], `mixed ${mode}`);
      const encodings = new Set(durable.map((r) => r.encoding ?? 1));
      console.info(
        `[review80 mixed ${mode}] runs=${durable.map((r) => `${String(r.level)}${r.continues === true ? "c" : "f"}${String(r.entryCount)}e${String(r.encoding ?? 1)}`).join(" ")}`,
      );
      expect(encodings.has(2), "encoding-2 runs").toBe(true);
      if (mode === "off")
        expect(
          durable.some((r) => r.continues === true && r.encoding === 2),
          "an encoding-2 run in pieces",
        ).toBe(true);
      expect(core.harness.path.maintenance.mergeFailures).toBe(0);
      const check = async (when: string) => {
        const rows = valuesOf(await core.execute("SELECT id, k FROM m ORDER BY id"));
        expect(rows.length).toBe(model.size);
        for (const row of rows)
          expect(row[1] === model.get(Number(row[0])), `${when}: row ${String(row[0])}`).toBe(true);
        for (const [id, k] of model)
          if (id % 4 === 0 || id % 500 === 0 || id % 500 === 1)
            expect(
              valuesOf(await core.execute("SELECT id FROM m WHERE k = $1", [k])),
              `${when}: probe ${String(id)}`,
            ).toEqual([[id]]);
        let attempt = 0;
        for (const id of [1, 500, 501, 1000, 2600, 3999, 4000]) {
          attempt += 1;
          expect(
            await stateOf(core, "INSERT INTO m VALUES ($1, $2)", [
              7_000_000 + attempt + (when === "reopened" ? 50 : 0),
              keyOf(id),
            ]),
            `${when}: duplicate ${String(id)}`,
          ).toBe("23505");
        }
      };
      await check("written");
      await core.harness.space.audit();
      await core.reopen();
      await check("reopened");
      await core.harness.space.audit();
    } finally {
      await core.close().catch(() => undefined);
    }
  }
}, 600_000);
