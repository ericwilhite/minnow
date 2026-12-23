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
import { afterAll, describe, expect, it } from "vitest";
import { createReach, STAGED_CREATE_INDEX_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { openOwner } from "../owner/native-boot.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import type { Statement } from "../access/modify.js";
import type { Snapshot } from "../access/snapshot.js";
import { need } from "../write/bytes.js";
import type { WritePathImpl } from "../write/engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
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
          await path.quiesce();
          await harness.space.audit();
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

    // Reopen under the same 32 MiB cap and verify the new index and every row survived.
    await runSession(async (client) => {
      const check = await client.query("SELECT count(*), sum(v) FROM t");
      expect(check.rows()).toEqual([[rows, (rows * (rows + 1) * 3) / 2]]);
      const probe = await client.query("SELECT id, v FROM t WHERE v = 359997");
      expect(probe.rows()).toEqual([[119999, 359997]]);
    });
  }, 60_000);
});
