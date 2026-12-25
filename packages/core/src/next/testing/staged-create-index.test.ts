/**
 * Staging writes after `CREATE INDEX` in the same transaction:
 *   - Writes inserted after `CREATE INDEX` on a committed table stage to disk instead of staying
 *     resident in memory until commit.
 *   - The staged root entry carries runs for the newly created index alongside committed indexes,
 *     preserving R25 extent reachability, in-transaction secondary index reads, savepoint
 *     truncation/rollback, `DROP INDEX`, commit replay, fold, and unclaimed-staging cleanup.
 *   - Rows inserted before `CREATE INDEX` in the same transaction remain emitted before the
 *     `createIndex` catalog effect, never pulled across the catalog boundary by `publishedRows`.
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import { createReach, STAGED_CREATE_INDEX_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { ProtocolClient } from "../owner/client.js";
import { openOwner } from "../owner/native-boot.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import type { Statement } from "../access/modify.js";
import type { Snapshot } from "../access/snapshot.js";
import { need } from "../write/bytes.js";
import { WritePathImpl } from "../write/engine.js";
import { rowLocator } from "../write/view.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
} from "../write/test-support.js";

const FREE = { allocate: () => true, free: () => undefined };
const reach = createReach("staged createIndex", STAGED_CREATE_INDEX_REACH);

function lcg(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s;
  };
}

async function probeIndex(
  view: Snapshot,
  tableId: number,
  indexId: number,
  values: readonly number[],
): Promise<Map<number, number>> {
  const keys = new KeyBatch(FREE);
  encodeKeyBatch(
    "equality",
    [{ vector: ints(values), direction: "asc", nulls: "first" }],
    { length: values.length, selection: null },
    keys,
  );
  const out = {
    probes: new Int32Array(values.length * 4 + 16),
    locators: new Float64Array(values.length * 4 + 16),
    count: 0,
  };
  await view.index(tableId, indexId).probe(keys, out);
  keys.close();
  const counts = new Map<number, number>();
  for (let i = 0; i < out.count; i++) {
    const p = out.probes[i] ?? 0;
    const val = values[p] ?? 0;
    counts.set(val, (counts.get(val) ?? 0) + 1);
  }
  return counts;
}

async function verifySnapshot(
  view: Snapshot,
  tableId: number,
  model: ReadonlyMap<number, number>,
  label: string,
): Promise<void> {
  const actual = new Map<number, number>();
  for (const row of await rowsOf(view, tableId)) actual.set(Number(row[0]), Number(row[1]));
  expect(actual, `${label}: table rows`).toEqual(model);

  const def = need(view.catalog.table(tableId));
  const ids = [...model.keys()];
  if (ids.length > 0) {
    const pkCounts = await probeIndex(view, tableId, need(def.primaryKey), ids);
    for (const id of ids) expect(pkCounts.get(id), `${label}: pk(${String(id)})`).toBe(1);
  }
  for (const idx of def.indexes) {
    if (idx.id === def.primaryKey) continue;
    const expectedByVal = new Map<number, number>();
    for (const v of model.values()) expectedByVal.set(v, (expectedByVal.get(v) ?? 0) + 1);
    const vals = [...expectedByVal.keys()];
    if (vals.length === 0) continue;
    const found = await probeIndex(view, tableId, idx.id, vals);
    for (const [v, count] of expectedByVal)
      expect(found.get(v) ?? 0, `${label}: idx ${idx.name} val=${String(v)}`).toBe(count);
  }
}

async function verifyPath(
  path: WritePathImpl,
  tableId: number,
  model: ReadonlyMap<number, number>,
  label: string,
): Promise<void> {
  const view = path.pin();
  try {
    await verifySnapshot(view, tableId, model, label);
  } finally {
    view.release();
  }
}

async function verifyInTx(
  tx: Awaited<ReturnType<WritePathImpl["begin"]>>,
  tableId: number,
  model: ReadonlyMap<number, number>,
  label: string,
): Promise<void> {
  const s = tx.statement({ rules });
  try {
    await verifySnapshot(s.view, tableId, model, label);
  } finally {
    await s.end();
  }
}

describe("staging writes after CREATE INDEX in the same transaction", () => {
  afterAll(() => {
    reach.assertReached();
  });

  for (const seed of seedsFor("next-staged-create-index", [0x81a1, 0x81a2])) {
    it(`generated CREATE INDEX + staged writes matches oracle across commits, rollbacks, savepoints, drops, and crashes (seed ${String(seed)})`, async () => {
      const nextRand = lcg(seed);
      const int = (n: number) => nextRand() % n;
      const harness = new Harness("strict", "sim", 8);
      let path = await harness.open();
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0;
      });
      const vCol = need(path.catalog.table(t)?.columns[1]).id;
      const model = new Map<number, number>();
      let nextId = 1;
      let idxSeq = 1;

      const insertRows = async (
        s: Statement,
        count: number,
        mine: Map<number, number>,
      ): Promise<void> => {
        for (let off = 0; off < count; off += 6) {
          const step = Math.min(6, count - off);
          const ids: number[] = [];
          const vals: number[] = [];
          for (let k = 0; k < step; k++) {
            const id = nextId++;
            const val = id * 10 + (id % 3);
            ids.push(id);
            vals.push(val);
            mine.set(id, val);
          }
          await s.table(t).insert(batch(ints(ids), ints(vals)), null);
        }
      };

      // Seed a few initial committed rows so CREATE INDEX also exercises backfill.
      await autocommit(path, async (s) => {
        await insertRows(s, 10, model);
      });
      await path.quiesce();

      const scenarios = [
        "commit-fold",
        "commit-crash-replay",
        "rollback",
        "crash-before-commit",
        "savepoint-truncate",
        "savepoint-across-create",
        "pre-and-post-create",
        "drop-after-stage",
        "stage-before-then-create",
      ] as const;

      for (let round = 0; round < scenarios.length + 6; round++) {
        reach.beginHistory();
        const scenario =
          round < scenarios.length
            ? need(scenarios[round])
            : need(scenarios[int(scenarios.length)]);
        const mine = new Map(model);
        const tx = await path.begin();

        const createIdx = async (): Promise<number> => {
          const s = tx.statement({ rules });
          const created = await s.changeCatalog({
            kind: "createIndex",
            index: {
              tableId: t,
              name: `idx_${String(seed)}_${String(idxSeq++)}`,
              columnIds: [vCol],
              unique: false,
              role: "secondary",
            },
          });
          await s.end();
          return need(created.id);
        };

        if (scenario === "pre-and-post-create") {
          // Insert a few rows before CREATE INDEX (kept before catalog change), then CREATE INDEX,
          // then bulk insert enough rows to stage post-CREATE INDEX memtables.
          const s0 = tx.statement({ rules });
          await insertRows(s0, 5, mine);
          await s0.end();
          const indexId = await createIdx();
          const stagesBefore = path.maintenance.stages;
          const s1 = tx.statement({ rules });
          await insertRows(s1, 30, mine);
          await s1.end();
          expect(path.maintenance.stages).toBeGreaterThan(stagesBefore);
          const stagedEntry = path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0];
          expect(stagedEntry?.indexRuns.some((r) => r.indexId === indexId)).toBe(true);
          reach.reach("staged after createIndex");
          reach.reach("pre-index inserts kept before createIndex while post-index staged");
          await verifyInTx(tx, t, mine, `seed ${String(seed)} pre+post in-tx`);
          reach.reach("staged index runs readable in-tx");
          await (
            await tx.commit(null)
          ).durable;
          for (const [k, v] of mine) model.set(k, v);
          await path.quiesce();
          await harness.space.audit();
          await verifyPath(path, t, model, `seed ${String(seed)} pre+post after fold`);
          continue;
        }

        if (scenario === "stage-before-then-create") {
          // Stage rows BEFORE CREATE INDEX, then CREATE INDEX, then insert more rows.
          // Post-CREATE INDEX rows must NOT join the earlier staging entry (which emits before
          // CREATE INDEX).
          const s0 = tx.statement({ rules });
          await insertRows(s0, 24, mine);
          await s0.end();
          const stagedBefore =
            path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0]?.rowCount ?? 0;
          expect(stagedBefore).toBeGreaterThan(0);
          await createIdx();
          const s1 = tx.statement({ rules });
          await insertRows(s1, 20, mine);
          await s1.end();
          const stagedAfter =
            path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0]?.rowCount ?? 0;
          expect(stagedAfter).toBe(stagedBefore);
          await verifyInTx(tx, t, mine, `seed ${String(seed)} stage-before in-tx`);
          await (
            await tx.commit(null)
          ).durable;
          for (const [k, v] of mine) model.set(k, v);
          // Crash before flush to prove replay ordering is exact.
          path = await harness.crash();
          await verifyPath(path, t, model, `seed ${String(seed)} stage-before replay`);
          await path.quiesce();
          await harness.space.audit();
          continue;
        }

        if (scenario === "savepoint-across-create") {
          const sp = tx.savepoint();
          const savedNext = nextId;
          const indexId = await createIdx();
          const stagesBefore = path.maintenance.stages;
          const s1 = tx.statement({ rules });
          await insertRows(s1, 24, mine);
          await s1.end();
          expect(path.maintenance.stages).toBeGreaterThan(stagesBefore);
          const stagedEntry = path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0];
          expect(stagedEntry?.indexRuns.some((r) => r.indexId === indexId)).toBe(true);
          tx.rollbackTo(sp);
          nextId = savedNext;
          mine.clear();
          for (const [k, v] of model) mine.set(k, v);
          // Insert a couple of normal rows and commit.
          const s2 = tx.statement({ rules });
          await insertRows(s2, 3, mine);
          await s2.end();
          await (
            await tx.commit(null)
          ).durable;
          for (const [k, v] of mine) model.set(k, v);
          reach.reach("savepoint rollback across createIndex dropped staging");
          await path.quiesce();
          await harness.space.audit();
          await verifyPath(path, t, model, `seed ${String(seed)} sp-across-create`);
          continue;
        }

        const indexId = await createIdx();
        const stagesBefore = path.maintenance.stages;
        const s1 = tx.statement({ rules });
        await insertRows(s1, 24, mine);
        await s1.end();
        expect(path.maintenance.stages).toBeGreaterThan(stagesBefore);
        const stagedEntry = path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0];
        expect(stagedEntry?.indexRuns.some((r) => r.indexId === indexId)).toBe(true);
        reach.reach("staged after createIndex");
        await verifyInTx(tx, t, mine, `seed ${String(seed)} round ${String(round)} in-tx`);
        reach.reach("staged index runs readable in-tx");

        if (scenario === "savepoint-truncate") {
          // Insert half a memtable, savepoint, finish the memtable + more so it stages, then
          // roll back to the savepoint so restage truncates the staged memtable!
          const sPre = tx.statement({ rules });
          await insertRows(sPre, 3, mine);
          await sPre.end();
          const sp = tx.savepoint();
          const snapshotBeforeSp = new Map(mine);
          const sPost = tx.statement({ rules });
          await insertRows(sPost, 20, mine);
          await sPost.end();
          tx.rollbackTo(sp);
          mine.clear();
          for (const [k, v] of snapshotBeforeSp) mine.set(k, v);
          await (
            await tx.commit(null)
          ).durable;
          for (const [k, v] of mine) model.set(k, v);
          expect(path.maintenance.stagedTruncations).toBeGreaterThan(0);
          reach.reach("savepoint rollback truncated staged after createIndex");
          path = await harness.crash();
          await verifyPath(path, t, model, `seed ${String(seed)} sp-truncate replay`);
          await path.quiesce();
          await harness.space.audit();
          continue;
        }

        if (scenario === "drop-after-stage") {
          const sDrop = tx.statement({ rules });
          await sDrop.changeCatalog({ kind: "dropIndex", indexId });
          await sDrop.end();
          await (
            await tx.commit(null)
          ).durable;
          for (const [k, v] of mine) model.set(k, v);
          reach.reach("dropped newly created index after staging");
          path = await harness.crash();
          await verifyPath(path, t, model, `seed ${String(seed)} drop-after-stage replay`);
          await path.quiesce();
          await harness.space.audit();
          continue;
        }

        if (scenario === "rollback") {
          tx.rollback();
          reach.reach("rolled back staged createIndex");
          await path.quiesce();
          await path.recycleLog();
          await harness.space.audit();
          await verifyPath(path, t, model, `seed ${String(seed)} rollback`);
          continue;
        }

        if (scenario === "crash-before-commit") {
          path = await harness.crash();
          reach.reach("crashed before commit dropped unclaimed new-index staging");
          await path.recycleLog();
          await harness.space.audit();
          await verifyPath(path, t, model, `seed ${String(seed)} crash-before-commit`);
          continue;
        }

        if (scenario === "commit-crash-replay") {
          await (
            await tx.commit(null)
          ).durable;
          for (const [k, v] of mine) model.set(k, v);
          path = await harness.crash();
          reach.reach("replayed after commit crash with new index");
          await verifyPath(path, t, model, `seed ${String(seed)} commit-crash-replay`);

          // Verify no completely empty memtable (no rows, no deltas, no build) sits ahead of staged.
          const viewAfterCrash = need(path.state().tables.get(t));
          for (const memtable of viewAfterCrash.memtables) {
            const completelyEmpty =
              memtable.rowCount === 0 &&
              memtable.built === null &&
              memtable.deletions.size === 0 &&
              [...memtable.deltas.values()].every((delta) => delta.entryCount === 0);
            expect(completelyEmpty).toBe(false);
          }

          // Immediately delete rows spanning BOTH committed groups and replayed staged memtables
          // BEFORE quiesce/flush so segmentEnd & rowLocator must step past any rowless carrier.
          const allRowIds = [...model.keys()].sort((a, b) => a - b);
          if (allRowIds.length >= 6) {
            const targetIds = [
              need(allRowIds[0]),
              need(allRowIds[1]),
              need(allRowIds[allRowIds.length - 2]),
              need(allRowIds[allRowIds.length - 1]),
            ];
            await autocommit(path, async (s) => {
              const def = need(s.view.catalog.table(t));
              const keys = new KeyBatch(FREE);
              encodeKeyBatch(
                "equality",
                [{ vector: ints(targetIds), direction: "asc", nulls: "first" }],
                { length: targetIds.length, selection: null },
                keys,
              );
              const out = {
                probes: new Int32Array(targetIds.length * 2 + 8),
                locators: new Float64Array(targetIds.length * 2 + 8),
                count: 0,
              };
              await s.view.index(t, need(def.primaryKey)).probe(keys, out);
              keys.close();
              const locs = Array.from(out.locators.subarray(0, out.count));
              expect(locs).toHaveLength(targetIds.length);
              await s.table(t).delete(batch(locators(locs, t)), null);
              for (const id of targetIds) model.delete(id);
              // Also insert an updated row right away in the same transaction.
              const newId = nextId++;
              const newVal = newId * 10 + (newId % 3);
              await s.table(t).insert(batch(ints([newId]), ints([newVal])), null);
              model.set(newId, newVal);
            });
            await verifyPath(path, t, model, `seed ${String(seed)} immediate post-reopen write`);
            reach.reach(
              "reopened staged createIndex deleted and updated across group and staged boundary",
            );
          }

          await path.quiesce();
          await harness.space.audit();
          const integrity = await path.checkIntegrity();
          expect(integrity.ok, integrity.issues.join("; ")).toBe(true);
          reach.reach("reopened staged createIndex passed checkIntegrity after immediate writes");
          await verifyPath(path, t, model, `seed ${String(seed)} commit-crash-replay folded`);
          continue;
        }

        // commit-fold
        await (
          await tx.commit(null)
        ).durable;
        for (const [k, v] of mine) model.set(k, v);
        await path.quiesce();
        await harness.space.audit();
        reach.reach("committed and folded with new index");
        await verifyPath(path, t, model, `seed ${String(seed)} commit-fold`);
      }

      await path.quiesce();
      await path.recycleLog();
      await harness.space.audit();
      await verifyPath(path, t, model, `seed ${String(seed)} final`);
      await harness.close();
    }, 120_000);
  }

  it("stages bulk INSERT after CREATE INDEX in the same transaction under a 32 MiB cap and preserves index lookups across reopen", async () => {
    const cap = 32 * 1024 * 1024;
    const backend = new SimBackend(new SimDisk());
    const rows = 120_000;
    const runSession = async (fn: (client: ProtocolClient) => Promise<void>) => {
      const owner = await openOwner({ backend, durability: "relaxed", memoryLimitBytes: cap });
      const channel = new MessageChannel();
      const client = new ProtocolClient();
      try {
        owner.accept(channel.port2);
        await client.connect(channel.port1);
        await fn(client);
      } finally {
        client.close();
        await owner.close();
      }
    };

    await runSession(async (client) => {
      await client.query(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, pad TEXT NOT NULL)",
      );
      await client.query(
        "INSERT INTO t SELECT i, i * 3, repeat('x', 220) FROM generate_series(1, 5000) AS g(i)",
      );

      await client.query("BEGIN");
      await client.query("CREATE INDEX idx_t_v ON t(v)");
      await client.query(
        `INSERT INTO t SELECT i, i * 3, repeat('y', 220) FROM generate_series(5001, ${String(rows)}) AS g(i)`,
      );
      await client.query("COMMIT");

      const check = await client.query(
        "SELECT count(*), min(id), max(id) FROM t WHERE v BETWEEN 15000 AND 360000",
      );
      expect(check.rows()).toEqual([[rows - 5000 + 1, 5000, rows]]);
    });

    // Reopen under the same 32 MiB cap and immediately run UPDATE and DELETE spanning the
    // boundary between the flushed group (1..5000) and replayed staged rows (5001..rows).
    const db = await MinnowDatabase.open({
      backend,
      durability: "relaxed",
      memoryLimitBytes: cap,
    });
    try {
      await db.execute("UPDATE t SET v = v + 1 WHERE id BETWEEN 4500 AND 5500");
      await db.execute("DELETE FROM t WHERE id BETWEEN 4800 AND 5200");
      await db.execute("UPDATE t SET v = 0 WHERE v BETWEEN 12000 AND 20000");

      const check = await db.query("SELECT count(*) FROM t");
      expect(check.tuples()).toEqual([[rows - 401]]);
      const probe = await db.query("SELECT id, v FROM t WHERE v = 359997");
      expect(probe.tuples()).toEqual([[119999, 359997]]);
      const integrity = await db.checkIntegrity();
      expect(integrity.ok, integrity.issues.join("; ")).toBe(true);
    } finally {
      await db.close();
    }
  }, 60_000);

  it("drops the emptied live memtable before a spilled createIndex build on replay and passes checkIntegrity", async () => {
    const spy = vi.spyOn(WritePathImpl.prototype, "indexBuildBytes", "get").mockReturnValue(512);
    const harness = new Harness("strict", "sim", 8);
    try {
      let path = await harness.open();
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("a", [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0;
        const ids = Array.from({ length: 30 }, (_, i) => 1000 + i);
        const vals = ids.map((id) => id % 7);
        await s.table(t).insert(batch(ints(ids), ints(vals)), null);
      });
      await path.quiesce();

      const vCol = need(path.catalog.table(t)?.columns[1]).id;
      const tx = await path.begin();
      const s0 = tx.statement({ rules });
      await s0.changeCatalog({
        kind: "createIndex",
        index: {
          tableId: t,
          name: "i1",
          columnIds: [vCol],
          unique: false,
          role: "secondary",
        },
      });
      await s0.end();
      const s1 = tx.statement({ rules });
      for (let off = 0; off < 60; off += 6) {
        const ids = Array.from({ length: 6 }, (_, i) => off + i + 1);
        await s1.table(t).insert(batch(ints(ids), ints(ids.map((id) => id % 7))), null);
      }
      await s1.end();
      await (
        await tx.commit(null)
      ).durable;

      path = await harness.crash();
      const view = need(path.state().tables.get(t));
      const emptyNonBuilt = view.memtables.filter(
        (m) =>
          m.rowCount === 0 &&
          m.built === null &&
          m.deletions.size === 0 &&
          [...m.deltas.values()].every((delta) => delta.entryCount === 0),
      );
      expect(emptyNonBuilt).toHaveLength(0);
      expect(view.memtables.some((m) => m.built !== null)).toBe(true);
      expect(view.memtables.some((m) => m.staged !== null)).toBe(true);
      reach.reach(
        "reopened spilled createIndex build dropped empty live memtable before build carrier",
      );

      // Immediately delete across both flushed group (rowIds 1..30) and staged rows (31..).
      await autocommit(path, async (s) => {
        const locs = [
          rowLocator(view, 1),
          rowLocator(view, 15),
          rowLocator(view, 30),
          rowLocator(view, 31),
          rowLocator(view, 40),
        ];
        await s.table(t).delete(batch(locators(locs, t)), null);
      });
      await path.quiesce();
      const integrity = await path.checkIntegrity();
      expect(integrity.ok, integrity.issues.join("; ")).toBe(true);
      await harness.close();
    } finally {
      spy.mockRestore();
    }
  }, 60_000);

  it("never lets post-DDL rows join an earlier staging entry across CREATE INDEX or DROP INDEX", async () => {
    const harness = new Harness("strict", "sim", 8);
    let path = await harness.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT), column("w", INT)]),
          })
        ).id ?? 0;
    });
    const vCol = need(path.catalog.table(t)?.columns[1]).id;
    const wCol = need(path.catalog.table(t)?.columns[2]).id;
    let nextId = 1;
    const model = new Map<number, [number, number]>();

    const insertChunk = async (
      s: Statement,
      count: number,
      mine: Map<number, [number, number]>,
    ) => {
      for (let off = 0; off < count; off += 6) {
        const take = Math.min(6, count - off);
        const ids: number[] = [];
        const vs: number[] = [];
        const ws: number[] = [];
        for (let k = 0; k < take; k++) {
          const id = nextId++;
          const v = id * 3;
          const w = id * 5;
          ids.push(id);
          vs.push(v);
          ws.push(w);
          mine.set(id, [v, w]);
        }
        await s.table(t).insert(batch(ints(ids), ints(vs), ints(ws)), null);
      }
    };

    // Case 1: CREATE INDEX i1 -> stage rows -> CREATE INDEX i2 -> insert more rows.
    // Rows after i2 must NOT join the staging entry created before i2.
    {
      const mine = new Map(model);
      const tx = await path.begin();
      const s0 = tx.statement({ rules });
      const i1 = need(
        (
          await s0.changeCatalog({
            kind: "createIndex",
            index: { tableId: t, name: "i1", columnIds: [vCol], unique: false, role: "secondary" },
          })
        ).id,
      );
      await s0.end();

      const s1 = tx.statement({ rules });
      await insertChunk(s1, 24, mine);
      await s1.end();
      const stagedBefore =
        path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0]?.rowCount ?? 0;
      expect(stagedBefore).toBeGreaterThan(0);

      const s2 = tx.statement({ rules });
      await s2.changeCatalog({
        kind: "createIndex",
        index: { tableId: t, name: "i2", columnIds: [wCol], unique: false, role: "secondary" },
      });
      await s2.end();

      const s3 = tx.statement({ rules });
      await insertChunk(s3, 24, mine);
      await s3.end();
      const stagedAfter =
        path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0]?.rowCount ?? 0;
      expect(stagedAfter).toBe(stagedBefore);

      // Also drop i1 and insert more rows: still must NOT join the earlier staging entry.
      const s4 = tx.statement({ rules });
      await s4.changeCatalog({ kind: "dropIndex", indexId: i1 });
      await s4.end();
      const s5 = tx.statement({ rules });
      await insertChunk(s5, 24, mine);
      await s5.end();
      const stagedAfterDrop =
        path.state().root.tables.find((tb) => tb.tableId === t)?.staged[0]?.rowCount ?? 0;
      expect(stagedAfterDrop).toBe(stagedBefore);

      await (
        await tx.commit(null)
      ).durable;
      for (const [k, v] of mine) model.set(k, v);
      path = await harness.crash();
      const view = path.pin();
      try {
        const rows = await rowsOf(view, t);
        expect(rows).toHaveLength(model.size);
      } finally {
        view.release();
      }
      await path.quiesce();
      const integrity = await path.checkIntegrity();
      expect(integrity.ok, integrity.issues.join("; ")).toBe(true);
    }

    await harness.close();
  }, 60_000);

  it("replays an insert after a rowless memtable when rolled-back staging advanced nextRowId", async () => {
    reach.beginHistory();
    // 1) Seed a flushed group (30 rows, compacted to row ids 31..60, TableRoot.nextRowId = 61).
    // 2) Hold flush publication so tx1 stays in the log while tx2 stages and rolls back.
    // 3) tx1 commits a spilled CREATE INDEX t_v (rowless build carrier m0) + an unstaged INSERT
    //    of 4 rows (logged at firstRowId = 61, NOT publishedRows).
    // 4) tx2 inserts 40 rows (stages and advances TableRoot.nextRowId >= 97) and rolls back.
    // 5) Crash before tx1 flushes. On replay, TableRoot.nextRowId >= 97 so spilled CREATE INDEX
    //    installs rowless carrier m0 at firstRowId >= 97, and #replayInsertStep for tx1's logged
    //    rows 61..64 calls #rowFloor(state, m1), which must skip rowless m0 to find floor 61.
    const spy = vi.spyOn(WritePathImpl.prototype, "indexBuildBytes", "get").mockReturnValue(200);
    let pauseFlush = false;
    let releaseFlush: (() => void) | null = null;
    const harness = new Harness("strict", "sim", 8, undefined, {
      beforeFlushPublish: async () => {
        if (!pauseFlush) return;
        await new Promise<void>((resolve) => {
          releaseFlush = resolve;
        });
      },
    });
    try {
      let path = await harness.open();
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT, false)]),
            })
          ).id,
        );
      });
      const vCol = need(path.catalog.table(t)?.columns[1]?.id);
      await autocommit(path, (s) =>
        s
          .table(t)
          .insert(
            batch(
              ints(Array.from({ length: 30 }, (_, k) => k + 1)),
              ints(Array.from({ length: 30 }, (_, k) => (k + 1) % 7)),
            ),
            null,
          ),
      );
      await path.compact();
      await path.quiesce();
      expect(need(path.state().tables.get(t)).groups.count).toBeGreaterThan(0);

      pauseFlush = true;
      const tx1 = await path.begin();
      const s1 = tx1.statement({ rules });
      await s1.changeCatalog({
        kind: "createIndex",
        index: { tableId: t, name: "t_v", columnIds: [vCol], unique: false, role: "secondary" },
      });
      await s1.end();
      const s2 = tx1.statement({ rules });
      await s2.table(t).insert(batch(ints([31, 32, 33, 34]), ints([1, 2, 3, 4])), null);
      await s2.end();
      expect(path.maintenance.stages).toBe(0);
      await (
        await tx1.commit(null)
      ).durable;

      // tx2 stages rows (advancing TableRoot.nextRowId past 90) and rolls back.
      const tx2 = await path.begin();
      const s3 = tx2.statement({ rules });
      for (let b = 0; b < 5; b++) {
        const base = 100 + b * 8;
        await s3
          .table(t)
          .insert(
            batch(
              ints(Array.from({ length: 8 }, (_, k) => base + k)),
              ints(Array.from({ length: 8 }, (_, k) => (base + k) % 7)),
            ),
            null,
          );
      }
      await s3.end();
      const rootBeforeRollback = path.state().root.tables.find((tb) => tb.tableId === t);
      expect(rootBeforeRollback?.staged.length).toBeGreaterThan(0);
      expect(rootBeforeRollback?.nextRowId ?? 0).toBeGreaterThan(80);
      tx2.rollback();

      // Crash and reopen: replay must skip rowless build carrier m0 in #rowFloor() to replay
      // tx1's logged rows 61..64 cleanly.
      pauseFlush = false;
      (releaseFlush as (() => void) | null)?.();
      path = await harness.crash();
      const afterCrash = need(path.state().tables.get(t));
      expect(afterCrash.memtables.some((m) => m.rowCount === 0 && m.built !== null)).toBe(true);
      const view = path.pin();
      try {
        const rows = await rowsOf(view, t);
        expect(rows).toHaveLength(34);
        expect(rows.map((r) => r[0])).toEqual(Array.from({ length: 34 }, (_, k) => k + 1));
      } finally {
        view.release();
      }
      await path.quiesce();
      const integrity = await path.checkIntegrity();
      expect(integrity.ok, integrity.issues.join("; ")).toBe(true);
      reach.reach("replayed insert past rowless carrier after rolled-back staging");
      await harness.close();
    } finally {
      pauseFlush = false;
      (releaseFlush as (() => void) | null)?.();
      spy.mockRestore();
    }
  }, 60_000);

  it("staged root retains runs for an index created and then dropped in the same transaction so fold retires its extents", async () => {
    const harness = new Harness("strict", "sim", 16);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT, false)]),
            })
          ).id,
        );
      });
      const vCol = need(path.catalog.table(t)?.columns[1]?.id);
      await autocommit(path, async (s) => {
        const ids = Array.from({ length: 16 }, (_, k) => k + 1);
        await s.table(t).insert(batch(ints(ids), ints(ids)), null);
      });
      await path.compact();

      // In one transaction: CREATE INDEX -> insert enough rows to stage runs for BOTH pk and the
      // new index -> DROP INDEX -> COMMIT. Final staging publication must still list the dropped
      // index's staged runs in TableRoot.staged.indexRuns so fold retires their extents cleanly.
      const tx = await path.begin();
      const sCreate = tx.statement({ rules });
      const createdIdxId = need(
        (
          await sCreate.changeCatalog({
            kind: "createIndex",
            index: {
              tableId: t,
              name: "t_v_ephemeral",
              columnIds: [vCol],
              unique: false,
              role: "secondary",
            },
          })
        ).id,
      );
      await sCreate.end();

      const sIns = tx.statement({ rules });
      for (let b = 0; b < 4; b++) {
        const ids = Array.from({ length: 16 }, (_, k) => 100 + b * 16 + k);
        await sIns.table(t).insert(batch(ints(ids), ints(ids.map((id) => id % 13))), null);
      }
      await sIns.end();
      expect(path.maintenance.stages).toBeGreaterThan(0);

      const sDrop = tx.statement({ rules });
      await sDrop.changeCatalog({ kind: "dropIndex", tableId: t, indexId: createdIdxId });
      await sDrop.end();

      const receipt = await tx.commit(null);
      await receipt.durable;

      // Before flush folds the staging, the staged root must still name the dropped index's runs.
      const stagedAfterCommit = path.state().root.tables.find((tb) => tb.tableId === t)?.staged;
      if (stagedAfterCommit !== undefined && stagedAfterCommit.length > 0) {
        const ids = stagedAfterCommit[0]?.indexRuns.map((r) => r.indexId) ?? [];
        expect(ids).toContain(createdIdxId);
      }

      await path.quiesce();
      await path.recycleLog();
      await harness.space.audit();
      const integrity = await path.checkIntegrity();
      expect(integrity.ok, integrity.issues.join("; ")).toBe(true);
    } finally {
      await harness.close();
    }
  }, 60_000);
});
