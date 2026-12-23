import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it } from "vitest";
import type { SequenceAccess } from "../access/write-path.js";
import { SequenceExhaustedError } from "../access/write-path.js";
import { compileStatement } from "../../engine/query.js";
import { MemoryBlockStore } from "../../storage/memory.js";
import { MinnowDatabase as LegacyMinnowDatabase } from "../../engine/database.js";
import { createExecutor } from "../exec/create.js";
import { EXECUTOR_COSTS } from "../exec/executor.js";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { MinnowDatabase } from "../owner/database.js";
import { decodeResult } from "../owner/result.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { autocommit, column, Harness } from "../write/test-support.js";

function normalize(value: unknown): unknown {
  if (typeof value === "bigint") {
    return Number.isSafeInteger(Number(value)) ? Number(value) : value.toString();
  }
  if (Array.isArray(value)) return value.map(normalize);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>).map(([k, v]) => [k, normalize(v)]),
    );
  }
  return value;
}

async function createPair(): Promise<{
  minnow: MinnowDatabase;
  pg: PGlite;
  close(): Promise<void>;
}> {
  const minnow = await MinnowDatabase.open({ backend: new MemoryBackend() });
  const pg = await PGlite.create();
  return {
    minnow,
    pg,
    async close() {
      await minnow.close();
      await pg.close();
    },
  };
}

async function execBoth(
  pair: { minnow: MinnowDatabase; pg: PGlite },
  sql: string,
): Promise<{ minnow: unknown[]; pg: unknown[] }> {
  const mRes = await pair.minnow.execute(sql);
  const pRes = await pair.pg.query(sql);
  return {
    minnow: normalize(mRes.rows()) as unknown[],
    pg: normalize(pRes.rows) as unknown[],
  };
}

describe("1.0 sequences against PGlite 18.3", () => {
  it("evaluates multi-sequence projections and INSERT ... SELECT in row-by-row left-to-right order", async () => {
    const pair = await createPair();
    try {
      await execBoth(pair, "CREATE SEQUENCE s");
      await execBoth(pair, "CREATE TABLE src (k INT)");
      await execBoth(pair, "INSERT INTO src VALUES (1), (2), (3)");
      await execBoth(pair, "CREATE TABLE dst (a BIGINT, b BIGINT)");
      await execBoth(pair, "INSERT INTO dst SELECT nextval('s'), currval('s') FROM src ORDER BY k");

      const dst = await execBoth(pair, "SELECT a, b FROM dst ORDER BY a");
      expect(dst.minnow).toEqual([
        { a: 1, b: 1 },
        { a: 2, b: 2 },
        { a: 3, b: 3 },
      ]);
      expect(dst.minnow).toEqual(dst.pg);

      const twoNext = await execBoth(
        pair,
        "SELECT nextval('s') AS x, nextval('s') AS y FROM src ORDER BY k",
      );
      expect(twoNext.minnow).toEqual([
        { x: 4, y: 5 },
        { x: 6, y: 7 },
        { x: 8, y: 9 },
      ]);
      expect(twoNext.minnow).toEqual(twoNext.pg);

      const summed = await execBoth(
        pair,
        "SELECT nextval('s') + nextval('s') AS total FROM src ORDER BY k",
      );
      expect(summed.minnow).toEqual([{ total: 21 }, { total: 25 }, { total: 29 }]);
      expect(summed.minnow).toEqual(summed.pg);
    } finally {
      await pair.close();
    }
  });

  it("supports volatile sequence evaluation alongside textcat, ::text casts, and JSON expressions", async () => {
    const pair = await createPair();
    try {
      await execBoth(pair, "CREATE TABLE serial_t (id SERIAL PRIMARY KEY, v TEXT)");
      await execBoth(pair, "CREATE TABLE src (k INT, a TEXT)");
      await execBoth(pair, "INSERT INTO src VALUES (1, 'alpha'), (2, 'beta')");

      await execBoth(pair, "INSERT INTO serial_t (v) SELECT a || '!' FROM src ORDER BY k");
      await execBoth(pair, "INSERT INTO serial_t (v) SELECT k::text FROM src ORDER BY k");
      const rows = await execBoth(pair, "SELECT id, v FROM serial_t ORDER BY id");
      expect(rows.minnow).toEqual([
        { id: 1, v: "alpha!" },
        { id: 2, v: "beta!" },
        { id: 3, v: "1" },
        { id: 4, v: "2" },
      ]);
      expect(rows.minnow).toEqual(rows.pg);

      await execBoth(pair, "CREATE SEQUENCE s");
      const projected = await execBoth(
        pair,
        "SELECT nextval('s')::text || '!' AS label FROM src ORDER BY k",
      );
      expect(projected.minnow).toEqual([{ label: "1!" }, { label: "2!" }]);
      expect(projected.minnow).toEqual(projected.pg);

      const filtered = await execBoth(
        pair,
        "SELECT k FROM src WHERE nextval('s')::text = '4' ORDER BY k",
      );
      expect(filtered.minnow).toEqual([{ k: 2 }]);
      expect(filtered.minnow).toEqual(filtered.pg);
    } finally {
      await pair.close();
    }
  });

  it("supports nextval/currval in RETURNING, ON CONFLICT DO UPDATE, and MERGE", async () => {
    const pair = await createPair();
    try {
      await execBoth(pair, "CREATE SEQUENCE s");
      await execBoth(pair, "CREATE TABLE t (k INT PRIMARY KEY, v TEXT)");

      const insRet = await execBoth(
        pair,
        "INSERT INTO t (k, v) VALUES (1, 'a'), (2, 'b') RETURNING k, nextval('s') AS n, currval('s') AS c",
      );
      expect(insRet.minnow).toEqual([
        { k: 1, n: 1, c: 1 },
        { k: 2, n: 2, c: 2 },
      ]);
      expect(insRet.minnow).toEqual(insRet.pg);

      const updRet = await execBoth(
        pair,
        "UPDATE t SET v = v || '!' WHERE k = 1 RETURNING k, v, nextval('s') AS n, currval('s') AS c",
      );
      expect(updRet.minnow).toEqual([{ k: 1, v: "a!", n: 3, c: 3 }]);
      expect(updRet.minnow).toEqual(updRet.pg);

      await execBoth(pair, "CREATE TABLE kv (k INT PRIMARY KEY, n BIGINT)");
      await execBoth(pair, "INSERT INTO kv VALUES (1, 100)");
      const upsertRet = await execBoth(
        pair,
        "INSERT INTO kv VALUES (1, 0), (2, 200) ON CONFLICT (k) DO UPDATE SET n = nextval('s') RETURNING k, n, currval('s') AS c",
      );
      expect(upsertRet.minnow).toEqual([
        { k: 1, n: 4, c: 4 },
        { k: 2, n: 200, c: 4 },
      ]);
      expect(upsertRet.minnow).toEqual(upsertRet.pg);

      await execBoth(
        pair,
        "MERGE INTO kv AS target USING (SELECT 1 AS k UNION ALL SELECT 3 AS k) AS u ON target.k = u.k " +
          "WHEN MATCHED THEN UPDATE SET n = nextval('s') " +
          "WHEN NOT MATCHED THEN INSERT (k, n) VALUES (u.k, nextval('s'))",
      );
      const afterMerge = await execBoth(pair, "SELECT k, n FROM kv ORDER BY k");
      expect(afterMerge.minnow).toEqual(afterMerge.pg);
    } finally {
      await pair.close();
    }
  });

  it("normalizes sequence names (::regclass, public., case folding, quotes, NULL)", async () => {
    const pair = await createPair();
    try {
      await execBoth(pair, "CREATE SEQUENCE s");
      await execBoth(pair, 'CREATE SEQUENCE "MixedSeq"');

      for (const sql of [
        "SELECT nextval('s'::regclass) AS v",
        "SELECT nextval('public.s') AS v",
        "SELECT nextval('PUBLIC.S') AS v",
        `SELECT nextval('"public"."s"') AS v`,
        "SELECT nextval('S') AS v",
        `SELECT nextval('"s"') AS v`,
        "SELECT currval('public.s'::regclass) AS v",
        `SELECT nextval('"MixedSeq"') AS v`,
        `SELECT nextval('public."MixedSeq"'::regclass) AS v`,
        `SELECT currval('"MixedSeq"'::regclass) AS v`,
        "SELECT nextval(NULL) AS v",
        "SELECT nextval(NULL::regclass) AS v",
        "SELECT currval(NULL::regclass) AS v",
      ]) {
        const res = await execBoth(pair, sql);
        expect(res.minnow, sql).toEqual(res.pg);
      }

      await expect(pair.minnow.execute("SELECT nextval('other.s')")).rejects.toMatchObject({
        sqlState: "42P01",
      });
      await expect(pair.minnow.execute("SELECT nextval('')")).rejects.toMatchObject({
        sqlState: "42602",
      });
      await expect(pair.minnow.execute(`SELECT nextval('""')`)).rejects.toMatchObject({
        sqlState: "42P01",
      });
      await expect(pair.minnow.execute("SELECT nextval('a.b.c')")).rejects.toMatchObject({
        sqlState: "0A000",
      });
    } finally {
      await pair.close();
    }
  });

  it("folds unquoted mixed-case SERIAL/IDENTITY derived sequence names while preserving quoted names", async () => {
    const pair = await createPair();
    try {
      await execBoth(pair, "CREATE TABLE Items (ID SERIAL PRIMARY KEY, v TEXT)");
      await execBoth(
        pair,
        "CREATE TABLE Ident (ID INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v TEXT)",
      );
      await execBoth(pair, 'CREATE TABLE "QuotedTbl" ("QuotedCol" SERIAL PRIMARY KEY, v TEXT)');

      for (const sql of [
        "SELECT nextval('items_id_seq') AS v",
        "SELECT nextval('Items_ID_seq') AS v",
        "SELECT nextval('ident_id_seq') AS v",
        "SELECT nextval('Ident_ID_seq') AS v",
        `SELECT nextval('"QuotedTbl_QuotedCol_seq"') AS v`,
      ]) {
        const res = await execBoth(pair, sql);
        expect(res.minnow, sql).toEqual(res.pg);
      }

      await expect(pair.minnow.execute(`SELECT nextval('"Items_ID_seq"')`)).rejects.toMatchObject({
        sqlState: "42P01",
      });
      await expect(pair.pg.query(`SELECT nextval('"Items_ID_seq"')`)).rejects.toThrow();
    } finally {
      await pair.close();
    }
  });

  it("rolls back TRUNCATE ... RESTART IDENTITY on ROLLBACK and ROLLBACK TO SAVEPOINT, and persists commits across reopen", async () => {
    const backend = new MemoryBackend();
    const minnow = await MinnowDatabase.open({ backend });
    const pg = await PGlite.create();
    try {
      const pair = { minnow, pg };
      await execBoth(pair, "CREATE TABLE t (id SERIAL PRIMARY KEY, v TEXT)");
      await execBoth(pair, "INSERT INTO t (v) VALUES ('a'), ('b'), ('c')");

      // Rollback after TRUNCATE RESTART IDENTITY must restore sequence to 4.
      await execBoth(pair, "BEGIN");
      await execBoth(pair, "TRUNCATE t RESTART IDENTITY");
      await execBoth(pair, "ROLLBACK");

      const afterRollback = await execBoth(pair, "INSERT INTO t (v) VALUES ('d') RETURNING id");
      expect(afterRollback.minnow).toEqual([{ id: 4 }]);
      expect(afterRollback.minnow).toEqual(afterRollback.pg);

      const seqAfterRollback = await execBoth(pair, "SELECT nextval('t_id_seq') AS n");
      expect(seqAfterRollback.minnow).toEqual([{ n: 5 }]);
      expect(seqAfterRollback.minnow).toEqual(seqAfterRollback.pg);

      // In-TX TRUNCATE RESTART IDENTITY + INSERT (id=1) + ROLLBACK must still leave sequence at 6.
      await execBoth(pair, "BEGIN");
      await execBoth(pair, "TRUNCATE t RESTART IDENTITY");
      const inTx = await execBoth(pair, "INSERT INTO t (v) VALUES ('in_tx') RETURNING id");
      expect(inTx.minnow).toEqual([{ id: 1 }]);
      expect(inTx.minnow).toEqual(inTx.pg);
      await execBoth(pair, "ROLLBACK");

      const afterInTxRollback = await execBoth(
        pair,
        "INSERT INTO t (v) VALUES ('after_rb') RETURNING id",
      );
      expect(afterInTxRollback.minnow).toEqual([{ id: 6 }]);
      expect(afterInTxRollback.minnow).toEqual(afterInTxRollback.pg);

      // SAVEPOINT + TRUNCATE RESTART IDENTITY + ROLLBACK TO SAVEPOINT must restore sequence to 7.
      await execBoth(pair, "BEGIN");
      await execBoth(pair, "SAVEPOINT sp");
      await execBoth(pair, "TRUNCATE t RESTART IDENTITY");
      await execBoth(pair, "ROLLBACK TO SAVEPOINT sp");
      const afterSp = await execBoth(pair, "INSERT INTO t (v) VALUES ('after_sp') RETURNING id");
      expect(afterSp.minnow).toEqual([{ id: 7 }]);
      expect(afterSp.minnow).toEqual(afterSp.pg);
      await execBoth(pair, "COMMIT");
    } finally {
      await minnow.close();
      await pg.close();
    }

    // Reopen after rolled-back TRUNCATE RESTART IDENTITY: sequence must NOT have been reset on disk.
    const reopenedAfterRb = await MinnowDatabase.open({ backend });
    try {
      await reopenedAfterRb.execute("BEGIN");
      await reopenedAfterRb.execute("TRUNCATE t RESTART IDENTITY");
      await reopenedAfterRb.execute("ROLLBACK");
    } finally {
      await reopenedAfterRb.close();
    }
    const reopenedVerify = await MinnowDatabase.open({ backend });
    try {
      const next = (
        await reopenedVerify.execute("INSERT INTO t (v) VALUES ('reopen_rb') RETURNING id")
      ).rows();
      expect(next).toEqual([{ id: 8 }]);

      // Committed TX with TRUNCATE RESTART IDENTITY + INSERT must persist next=2 across reopen.
      await reopenedVerify.execute("BEGIN");
      await reopenedVerify.execute("TRUNCATE t RESTART IDENTITY");
      const first = (
        await reopenedVerify.execute("INSERT INTO t (v) VALUES ('fresh_1') RETURNING id")
      ).rows();
      expect(first).toEqual([{ id: 1 }]);
      await reopenedVerify.execute("COMMIT");
    } finally {
      await reopenedVerify.close();
    }

    const reopenedAfterCommit = await MinnowDatabase.open({ backend });
    try {
      const second = (
        await reopenedAfterCommit.execute("INSERT INTO t (v) VALUES ('fresh_2') RETURNING id")
      ).rows();
      expect(second).toEqual([{ id: 2 }]);
    } finally {
      await reopenedAfterCommit.close();
    }
  });

  it("resets owned sequences on TRUNCATE ... RESTART IDENTITY and persists across reopen", async () => {
    const backend = new MemoryBackend();
    const minnow = await MinnowDatabase.open({ backend });
    const pg = await PGlite.create();
    try {
      const pair = { minnow, pg };
      await execBoth(pair, "CREATE TABLE items (id SERIAL PRIMARY KEY, label TEXT)");
      await execBoth(pair, "INSERT INTO items (label) VALUES ('a'), ('b')");
      await execBoth(pair, "TRUNCATE items RESTART IDENTITY");
      await execBoth(pair, "INSERT INTO items (label) VALUES ('after')");
      const restarted = await execBoth(pair, "SELECT id, label FROM items ORDER BY id");
      expect(restarted.minnow).toEqual([{ id: 1, label: "after" }]);
      expect(restarted.minnow).toEqual(restarted.pg);

      await execBoth(pair, "TRUNCATE items CONTINUE IDENTITY");
      await execBoth(pair, "INSERT INTO items (label) VALUES ('cont')");
      const continued = await execBoth(pair, "SELECT id, label FROM items ORDER BY id");
      expect(continued.minnow).toEqual([{ id: 2, label: "cont" }]);
      expect(continued.minnow).toEqual(continued.pg);

      await minnow.execute("TRUNCATE items RESTART IDENTITY");
    } finally {
      await minnow.close();
      await pg.close();
    }

    const reopened = await MinnowDatabase.open({ backend });
    try {
      await reopened.execute("INSERT INTO items (label) VALUES ('reopened')");
      const rows = (await reopened.query("SELECT id, label FROM items ORDER BY id")).rows();
      expect(rows).toEqual([{ id: 1, label: "reopened" }]);
    } finally {
      await reopened.close();
    }
  });

  it("consumes remaining values up to MAXVALUE before raising 2200H mid-batch", async () => {
    const pair = await createPair();
    try {
      await execBoth(pair, "CREATE SEQUENCE tiny MAXVALUE 3");
      await execBoth(pair, "CREATE TABLE src (k INT)");
      await execBoth(pair, "INSERT INTO src VALUES (1), (2), (3), (4), (5)");
      await execBoth(pair, "CREATE TABLE dst (n BIGINT)");

      await expect(
        pair.minnow.execute("INSERT INTO dst SELECT nextval('tiny') FROM src"),
      ).rejects.toMatchObject({ sqlState: "2200H" });
      await expect(
        pair.pg.query("INSERT INTO dst SELECT nextval('tiny') FROM src"),
      ).rejects.toThrow();

      // Sequence must stay exhausted at MAXVALUE (3), never rolled back to 1.
      await expect(pair.minnow.execute("SELECT nextval('tiny')")).rejects.toMatchObject({
        sqlState: "2200H",
      });
      await expect(pair.pg.query("SELECT nextval('tiny')")).rejects.toThrow();
    } finally {
      await pair.close();
    }
  });

  it("handles forced-async PendingSequenceError in Filter and Project without double-advancing and sets frame.requiresLsn", async () => {
    const harness = new Harness("strict", "memory");
    await harness.open();
    const spill = new MemorySpillService();
    try {
      await autocommit(harness.path, async (stmt) => {
        await stmt.changeCatalog({
          kind: "createTable",
          table: {
            name: "nums",
            columns: [column("k", { kind: "int32", bits: 32 }, false)],
            primaryKey: null,
            unique: [],
            checks: [],
            foreignKeys: [],
          },
        });
      });
      await autocommit(harness.path, async (stmt) => {
        await stmt.changeCatalog({
          kind: "createSequence",
          sequence: {
            name: "s",
            increment: 1n,
            min: 1n,
            max: 1000n,
            start: 1n,
            cycle: false,
            ownedBy: null,
          },
        });
      });
      await autocommit(harness.path, async (insStmt) => {
        const table = insStmt.view.catalog.tables.find((t) => t.name === "nums");
        if (!table) throw new Error("missing nums");
        await insStmt.table(table.id).insert(
          {
            length: 3,
            selection: null,
            columns: [
              {
                form: "flat",
                type: { kind: "int32", bits: 32 },
                length: 3,
                validity: null,
                data: { layout: "i32", values: Int32Array.of(10, 20, 30) },
              },
            ],
          },
          null,
        );
      });

      const lowerer = createLowerer();
      const executor = createExecutor();
      const lastBySeq = new Map<number, bigint>();
      let lastVal: bigint | undefined;
      const session = {
        record(id: number, value: bigint) {
          lastBySeq.set(id, value);
          lastVal = value;
        },
        current(id: number): bigint {
          const val = lastBySeq.get(id);
          if (val === undefined) throw new Error("currval not yet defined");
          return val;
        },
        last(): bigint {
          if (lastVal === undefined) throw new Error("lastval not yet defined");
          return lastVal;
        },
      };
      let counter = 1n;
      let reservedLsn = 500;
      const asyncSequences: SequenceAccess = {
        next(_id, count, out, offset) {
          return Promise.resolve().then(() => {
            if (counter + BigInt(count) - 1n > 1000n) throw new SequenceExhaustedError(_id);
            for (let i = 0; i < count; i++) {
              const v = counter++;
              if (out.repr === "safe") out.values[offset + i] = Number(v);
              else out.values[offset + i] = v;
            }
            reservedLsn += 1;
            return reservedLsn;
          });
        },
        set: () => Promise.resolve(++reservedLsn),
      };

      const runQuery = async (sql: string) => {
        const snapshot = harness.path.pin();
        try {
          const lowered = lowerer.lower(sql, {
            catalog: snapshot.catalog,
            statistics: { table: () => null },
            costs: EXECUTOR_COSTS,
          });
          if (lowered.kind !== "query") throw new Error("expected query plan");
          const prepared = executor.prepare(lowered.plan);
          const exec = prepared.execute({
            snapshot,
            statement: null,
            reads: chunkReads,
            parameters: [],
            governor: harness.governor,
            spill,
            statementTime: BigInt(Date.now()) * 1000n,
            queryId: 1,
            resultWindowBytes: 1024 * 1024,
            returning: "atExecuted",
            sequences: asyncSequences,
            sequenceSession: session,
          });
          const frameLsns: number[] = [];
          const rows: unknown[][] = [];
          const wireCols = prepared.columns.map((c) => ({
            name: c.name,
            type: c.type,
            nullable: c.nullable,
            sqlType: c.type.kind === "int64" ? "bigint" : "integer",
            render: c.type.kind === "int64" ? ("bigint" as const) : ("number" as const),
          }));
          for (;;) {
            const frame = await exec.results.next();
            if (frame === null) break;
            frameLsns.push(frame.requiresLsn);
            const decoded = decodeResult({
              columns: wireCols,
              frames: [frame.payload],
              summary: {
                command: "SELECT",
                rowCount: frame.payload.rowCount,
                counts: null,
                lsn: null,
                replayed: false,
                closedEarly: false,
                transaction: "idle",
                catalogVersion: snapshot.catalog.version,
              },
            });
            rows.push(...decoded.tuples());
            frame.release();
          }
          const summary = await exec.executed;
          return { rows, frameLsns, summary, observedLsn: snapshot.observedLsn };
        } finally {
          snapshot.release();
        }
      };

      // P1-2: ProjectOperator forced-async multi-sequence retry must NOT double-advance column 0.
      const proj = await runQuery("SELECT nextval('s'), nextval('s'), currval('s')");
      expect(proj.rows).toEqual([[1n, 2n, 2n]]);
      // P1-3: ResultFrame.requiresLsn must reflect the sequence reservation LSN (> observedLsn).
      expect(proj.frameLsns.length).toBeGreaterThan(0);
      expect(Math.max(...proj.frameLsns)).toBeGreaterThan(proj.observedLsn);
      expect(Math.max(...proj.frameLsns)).toBe(proj.summary.requiresLsn);

      // P1-2: FilterOperator forced-async single-sequence predicate must NOT leak PendingSequenceError.
      // counter is at 3; next 3 rows get 3, 4, 5 -> > 3 matches rows k=20 (4) and k=30 (5).
      const filt1 = await runQuery("SELECT k FROM nums WHERE nextval('s') > 3 ORDER BY k");
      expect(filt1.rows).toEqual([[20], [30]]);

      // P1-2: FilterOperator forced-async multi-sequence predicate runs row-by-row without double-advance.
      // counter is at 6; rows get (6,6), (7,7), (8,8) -> currval % 2 = 0 matches k=10 (6) and k=30 (8).
      const filt2 = await runQuery(
        "SELECT k FROM nums WHERE nextval('s') > 0 AND currval('s') % 2 = 0 ORDER BY k",
      );
      expect(filt2.rows).toEqual([[10], [30]]);

      // Numbers taken in a plan of their own, that of a subquery or of a CTE: the frame waits for
      // their reservation too. counter is at 9.
      for (const [sql, rows] of [
        ["SELECT (SELECT nextval('s'))", [[9n]]],
        [
          "WITH c AS (SELECT nextval('s') n FROM nums) SELECT a.n,b.n FROM c a JOIN c b ON a.n=b.n ORDER BY 1",
          [
            [10n, 10n],
            [11n, 11n],
            [12n, 12n],
          ],
        ],
      ] as const) {
        const inner = await runQuery(sql);
        expect(inner.rows, sql).toEqual(rows);
        expect(inner.observedLsn, sql).toBeLessThan(reservedLsn);
        expect(Math.min(...inner.frameLsns), sql).toBe(reservedLsn);
        expect(inner.summary.requiresLsn, sql).toBe(reservedLsn);
      }
    } finally {
      await harness.close();
    }
  });

  it("isolates uncommitted TRUNCATE ... RESTART IDENTITY across concurrent connections (rollback + savepoint)", async () => {
    const harness = new Harness("strict", "memory");
    await harness.open();
    const engine = composeEngine({
      planner: createLowerer(),
      writePath: harness.path,
      governor: harness.governor,
      reads: chunkReads,
      spill: new MemorySpillService(),
    });
    const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test" });
    const connA = new ProtocolClient();
    const connB = new ProtocolClient();
    const connC = new ProtocolClient();
    const chA = new MessageChannel();
    const chB = new MessageChannel();
    const chC = new MessageChannel();
    server.accept(chA.port1);
    server.accept(chB.port1);
    server.accept(chC.port1);
    await connA.connect(chA.port2);
    await connB.connect(chB.port2);
    await connC.connect(chC.port2);
    const waitTick = () => new Promise<void>((resolve) => setTimeout(resolve, 25));
    const run = async (client: ProtocolClient, sql: string) =>
      normalize(decodeResult(await client.query(sql)).rows());

    try {
      await run(connA, "CREATE TABLE t (id SERIAL PRIMARY KEY, v TEXT)");
      await run(connA, "CREATE SEQUENCE other_seq");
      await run(connA, "INSERT INTO t (v) VALUES ('a'), ('b'), ('c')");

      // Case 1: rollback collision — B must wait while A holds an uncommitted RESTART IDENTITY,
      // unrelated sequence C must NOT block, and after A rolls back B must receive 4 (never 1).
      await run(connA, "BEGIN");
      await run(connA, "TRUNCATE t RESTART IDENTITY");

      let bResolved = false;
      const bNext1 = run(connB, "SELECT nextval('t_id_seq') AS n").then((rows) => {
        bResolved = true;
        return rows;
      });
      await waitTick();
      expect(bResolved).toBe(false);

      // Unrelated sequence on C proceeds immediately without blocking on A's truncate.
      const cOther = await run(connC, "SELECT nextval('other_seq') AS n");
      expect(cOther).toEqual([{ n: 1 }]);
      expect(bResolved).toBe(false);

      await run(connA, "ROLLBACK");
      const bRes1 = await bNext1;
      expect(bRes1).toEqual([{ n: 4 }]);
      await run(connB, "INSERT INTO t (id, v) VALUES (4, 'from-B')");

      // Case 2: savepoint double-handout — A truncates, takes savepoint, truncates again;
      // B waits; A rolls back to savepoint (outer reset still active, so B keeps waiting),
      // inserts id=1 and commits; B wakes up and receives 2 (value 1 is never handed out twice).
      await run(connA, "BEGIN");
      await run(connA, "TRUNCATE t RESTART IDENTITY");
      await run(connA, "SAVEPOINT sp");
      await run(connA, "TRUNCATE t RESTART IDENTITY");

      let bResolved2 = false;
      const bNext2 = run(connB, "SELECT nextval('t_id_seq') AS n").then((rows) => {
        bResolved2 = true;
        return rows;
      });
      await waitTick();
      expect(bResolved2).toBe(false);

      await run(connA, "ROLLBACK TO SAVEPOINT sp");
      await waitTick();
      expect(bResolved2).toBe(false);

      const aIns = await run(connA, "INSERT INTO t (v) VALUES ('from-A') RETURNING id");
      expect(aIns).toEqual([{ id: 1 }]);
      expect(bResolved2).toBe(false);

      await run(connA, "COMMIT");
      const bRes2 = await bNext2;
      expect(bRes2).toEqual([{ n: 2 }]);

      // Case 3: partial savepoint undo — A truncates t1, sets savepoint sp, truncates t2.
      // B waits on t2_id_seq. When A rolls back to sp, t1 stays reset while t2 is undone;
      // B must wake immediately (before A commits) and receive 4, while A's next insert gets 5.
      await run(connA, "CREATE TABLE t1 (id SERIAL PRIMARY KEY, v TEXT)");
      await run(connA, "CREATE TABLE t2 (id SERIAL PRIMARY KEY, v TEXT)");
      await run(connA, "INSERT INTO t1 (v) VALUES ('a')");
      await run(connA, "INSERT INTO t2 (v) VALUES ('x'), ('y'), ('z')");

      await run(connA, "BEGIN");
      await run(connA, "TRUNCATE t1 RESTART IDENTITY");
      await run(connA, "SAVEPOINT sp");
      await run(connA, "TRUNCATE t2 RESTART IDENTITY");

      let bT2Resolved = false;
      const bT2Next = run(connB, "SELECT nextval('t2_id_seq') AS n").then((rows) => {
        bT2Resolved = true;
        return rows;
      });
      await waitTick();
      expect(bT2Resolved).toBe(false);

      await run(connA, "ROLLBACK TO SAVEPOINT sp");
      const bT2Res = await bT2Next;
      expect(bT2Res).toEqual([{ n: 4 }]);
      const aT2Ins = await run(connA, "INSERT INTO t2 (v) VALUES ('after_sp') RETURNING id");
      expect(aT2Ins).toEqual([{ id: 5 }]);
      await run(connA, "COMMIT");

      // Case 4: cancel while waiting on #txWait — B aborts its signal, rejects promptly without
      // consuming a sequence value, B's next SELECT 1 runs immediately while A is still open,
      // and after A rolls back C gets the unconsumed value (6).
      await run(connA, "BEGIN");
      await run(connA, "TRUNCATE t2 RESTART IDENTITY");

      const controller = new AbortController();
      const bCancelled = connB.query("SELECT nextval('t2_id_seq') AS n", [], {
        signal: controller.signal,
      });
      await waitTick();
      controller.abort(new Error("cancel"));
      await expect(bCancelled).rejects.toThrow();

      // B's connection must be immediately usable while A is still open.
      const bFollowUp = await run(connB, "SELECT 1 AS ok");
      expect(bFollowUp).toEqual([{ ok: 1 }]);

      await run(connA, "ROLLBACK");
      // Cancelled B must NOT have consumed 6; C receives 6.
      const cAfterCancel = await run(connC, "SELECT nextval('t2_id_seq') AS n");
      expect(cAfterCancel).toEqual([{ n: 6 }]);
    } finally {
      connA.close();
      connB.close();
      connC.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const port of [chA.port1, chA.port2, chB.port1, chB.port2, chC.port1, chC.port2]) {
        port.close();
      }
      await engine.close();
      await harness.close();
    }
  });

  it("supports ALTER TABLE ... ADD COLUMN SERIAL/IDENTITY on empty tables and refuses non-empty rewrite with 0A000", async () => {
    const pair = await createPair();
    const expectSame = async (sql: string) => {
      const r = await execBoth(pair, sql);
      expect(r.minnow).toEqual(r.pg);
    };
    const expectSameError = async (sql: string, expectedState: string) => {
      let mState: string | undefined;
      let pState: string | undefined;
      try {
        await pair.minnow.execute(sql);
      } catch (e) {
        mState = (e as { sqlState?: string }).sqlState;
      }
      try {
        await pair.pg.query(sql);
      } catch (e) {
        pState = (e as { code?: string }).code;
      }
      expect(mState).toBe(expectedState);
      expect(pState).toBe(expectedState);
    };
    try {
      await execBoth(pair, "CREATE TABLE t (a TEXT)");
      await execBoth(pair, "ALTER TABLE t ADD COLUMN s1 SERIAL");
      await execBoth(pair, "ALTER TABLE t ADD COLUMN s2 BIGSERIAL");
      await execBoth(pair, "ALTER TABLE t ADD COLUMN s3 SMALLSERIAL");
      await execBoth(pair, "ALTER TABLE t ADD COLUMN s4 INT GENERATED ALWAYS AS IDENTITY");
      await execBoth(
        pair,
        "ALTER TABLE t ADD COLUMN s5 INT GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 2)",
      );
      await expectSame("INSERT INTO t (a) VALUES ('x'), ('y') RETURNING *");
      await expectSame("SELECT nextval('t_s1_seq') AS n1, nextval('t_s5_seq') AS n5");

      // TRUNCATE ... RESTART IDENTITY resets sequences created by ADD COLUMN.
      await execBoth(pair, "TRUNCATE t RESTART IDENTITY");
      await expectSame("INSERT INTO t (a) VALUES ('after_trunc') RETURNING *");

      // DROP COLUMN removes the owned sequence.
      await execBoth(pair, "ALTER TABLE t DROP COLUMN s1");
      await expectSameError("SELECT nextval('t_s1_seq')", "42P01");

      // Conflicting NULL or DEFAULT with SERIAL / IDENTITY matches PG 42601.
      await execBoth(pair, "CREATE TABLE t2 (a TEXT)");
      await expectSameError("ALTER TABLE t2 ADD COLUMN s SERIAL NULL", "42601");
      await expectSameError("ALTER TABLE t2 ADD COLUMN s SERIAL DEFAULT 5", "42601");
      await expectSameError("CREATE TABLE t2_bad (id SERIAL DEFAULT 5)", "42601");
      await expectSameError("CREATE TABLE t2_bad2 (id SERIAL NULL)", "42601");
      await expectSameError(
        "ALTER TABLE t2 ADD COLUMN g INT GENERATED ALWAYS AS IDENTITY NULL",
        "42601",
      );
      await expectSameError(
        "ALTER TABLE t2 ADD COLUMN g INT GENERATED ALWAYS AS IDENTITY DEFAULT 5",
        "42601",
      );

      // 0.x engine isolation: ADD COLUMN SERIAL remains unchanged on the legacy 0.x path.
      const legacyStmt = compileStatement("ALTER TABLE Empty0 ADD COLUMN Ser SERIAL");
      expect(legacyStmt.kind).toBe("add-column");
      if (legacyStmt.kind === "add-column") {
        expect(legacyStmt.table).toBe("Empty0");
        expect(legacyStmt.column.name).toBe("Ser");
        expect(legacyStmt.column.nullable).toBe(true);
        expect(legacyStmt.column.defaultValue).toBeUndefined();
      }
      const legacyDb = new LegacyMinnowDatabase(new MemoryBlockStore());
      try {
        await legacyDb.execute("CREATE TABLE Empty0 (a TEXT)");
        await legacyDb.execute("ALTER TABLE Empty0 ADD COLUMN Ser SERIAL");
      } finally {
        await legacyDb.close();
      }

      // Non-empty table: adding SERIAL/IDENTITY requires rewriting existing rows -> 0A000 (never silent NULL).
      await pair.minnow.execute("CREATE TABLE nonempty (a TEXT)");
      await pair.minnow.execute("INSERT INTO nonempty (a) VALUES ('existing')");
      await expect(
        pair.minnow.execute("ALTER TABLE nonempty ADD COLUMN s SERIAL"),
      ).rejects.toMatchObject({ sqlState: "0A000" });
      await expect(
        pair.minnow.execute("ALTER TABLE nonempty ADD COLUMN g INT GENERATED ALWAYS AS IDENTITY"),
      ).rejects.toMatchObject({ sqlState: "0A000" });
    } finally {
      await pair.close();
    }
  });

  it("folds unquoted mixed-case table and column names consistently across DDL, DML, and queries", async () => {
    const pair = await createPair();
    const expectSame = async (sql: string) => {
      const r = await execBoth(pair, sql);
      expect(r.minnow).toEqual(r.pg);
    };
    const expectSameError = async (sql: string, expectedState: string) => {
      let mState: string | undefined;
      let pState: string | undefined;
      try {
        await pair.minnow.execute(sql);
      } catch (e) {
        mState = (e as { sqlState?: string }).sqlState;
      }
      try {
        await pair.pg.query(sql);
      } catch (e) {
        pState = (e as { code?: string }).code;
      }
      expect(mState).toBe(expectedState);
      expect(pState).toBe(expectedState);
    };
    try {
      await execBoth(pair, "CREATE TABLE Tr (ID SERIAL PRIMARY KEY, Val TEXT)");
      await expectSame("INSERT INTO tr (val) VALUES ('a') RETURNING id, val");
      await expectSame("INSERT INTO TR (Val) VALUES ('b') RETURNING ID, Val");
      await expectSame("SELECT * FROM tr ORDER BY id");
      await expectSame("SELECT * FROM TR ORDER BY ID");
      await expectSame("UPDATE tr SET val = 'a2' WHERE id = 1 RETURNING id, val");
      await expectSame("DELETE FROM TR WHERE ID = 2 RETURNING ID");
      await execBoth(pair, "TRUNCATE Tr RESTART IDENTITY");
      await execBoth(pair, "ALTER TABLE Tr ADD COLUMN Seq SERIAL");
      await expectSame("INSERT INTO tr (val) VALUES ('c') RETURNING id, val, seq");
      await expectSame("SELECT nextval('tr_id_seq') AS id_n, nextval('tr_seq_seq') AS seq_n");

      // Quoted mixed-case identifiers retain exact case and are not matched by folded unquoted names in DML/DDL.
      await execBoth(pair, 'CREATE TABLE "QuotedMix" ("ID" SERIAL PRIMARY KEY, "Val" TEXT)');
      await expectSame('INSERT INTO "QuotedMix" ("Val") VALUES (\'q\') RETURNING "ID", "Val"');
      await expectSame('SELECT * FROM "QuotedMix"');
      await expectSameError("INSERT INTO quotedmix (val) VALUES ('x')", "42P01");
      await expectSameError("INSERT INTO \"QuotedMix\" (val) VALUES ('x')", "42703");
    } finally {
      await pair.close();
    }
  });

  it("does not leak counter state from a rolled-back sequence to a later sequence that reuses its id", async () => {
    const pair = await createPair();
    try {
      // Full ROLLBACK of descending identity followed by ADD COLUMN SMALLSERIAL.
      await execBoth(pair, "BEGIN");
      await execBoth(
        pair,
        "CREATE TABLE rolled_t (d INT GENERATED BY DEFAULT AS IDENTITY (INCREMENT BY -1), a TEXT)",
      );
      await execBoth(pair, "INSERT INTO rolled_t (a) VALUES ('a'), ('b'), ('c')");
      await execBoth(pair, "ROLLBACK");

      await execBoth(pair, "CREATE TABLE u (a TEXT)");
      await execBoth(pair, "ALTER TABLE u ADD COLUMN s SMALLSERIAL");
      const r1 = await execBoth(pair, "INSERT INTO u (a) VALUES ('x'), ('y') RETURNING a, s");
      expect(r1.minnow).toEqual([
        { a: "x", s: 1 },
        { a: "y", s: 2 },
      ]);
      expect(r1.minnow).toEqual(r1.pg);

      // ROLLBACK TO SAVEPOINT past CREATE SEQUENCE also leaves no leftover counter.
      await execBoth(pair, "BEGIN");
      await execBoth(pair, "SAVEPOINT sp");
      await execBoth(pair, "CREATE SEQUENCE tmp_seq START WITH 100");
      await execBoth(pair, "SELECT nextval('tmp_seq')");
      await execBoth(pair, "ROLLBACK TO SAVEPOINT sp");
      await execBoth(pair, "CREATE SEQUENCE fresh_seq");
      const r2 = await execBoth(pair, "SELECT nextval('fresh_seq') AS n");
      expect(r2.minnow).toEqual([{ n: 1 }]);
      expect(r2.minnow).toEqual(r2.pg);
      await execBoth(pair, "COMMIT");
    } finally {
      await pair.close();
    }

    // Reopen durability: a rolled-back uncommitted sequence leaves zero WAL reservations behind.
    const backend = new MemoryBackend();
    const db1 = await MinnowDatabase.open({ backend });
    await db1.execute("BEGIN");
    await db1.execute(
      "CREATE TABLE rb (d BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 100000), a TEXT)",
    );
    await db1.execute("INSERT INTO rb (a) VALUES ('gone')");
    await db1.execute("ROLLBACK");
    await db1.execute("CREATE TABLE live_u (a TEXT)");
    await db1.execute("ALTER TABLE live_u ADD COLUMN s SMALLSERIAL");
    await db1.close();

    const db2 = await MinnowDatabase.open({ backend });
    try {
      const rows = (
        await db2.execute("INSERT INTO live_u (a) VALUES ('ok') RETURNING a, s")
      ).rows();
      expect(rows).toEqual([{ a: "ok", s: 1 }]);
    } finally {
      await db2.close();
    }

    // Commit-then-reopen durability for sequences created and consumed inside one transaction
    // (protects `entry.emit = true` on `#nextFromOverlay`), plus SAVEPOINT after CREATE.
    const commitBackend = new MemoryBackend();
    const c1 = await MinnowDatabase.open({ backend: commitBackend });
    await c1.execute("BEGIN");
    await c1.execute("CREATE TABLE tx_seq (id SERIAL PRIMARY KEY, a TEXT)");
    await c1.execute("INSERT INTO tx_seq (a) VALUES ('a'), ('b'), ('c')");
    await c1.execute("CREATE TABLE sp_seq (id SERIAL PRIMARY KEY, a TEXT)");
    const sp1 = (await c1.execute("INSERT INTO sp_seq (a) VALUES ('one') RETURNING id")).rows();
    expect(sp1).toEqual([{ id: 1 }]);
    await c1.execute("SAVEPOINT after_create");
    const sp2 = (await c1.execute("INSERT INTO sp_seq (a) VALUES ('rolled') RETURNING id")).rows();
    expect(sp2).toEqual([{ id: 2 }]);
    await c1.execute("ROLLBACK TO SAVEPOINT after_create");
    const sp3 = (await c1.execute("INSERT INTO sp_seq (a) VALUES ('three') RETURNING id")).rows();
    expect(sp3).toEqual([{ id: 3 }]);
    await c1.execute("COMMIT");
    await c1.close();

    const c2 = await MinnowDatabase.open({ backend: commitBackend });
    try {
      const txNext = (
        await c2.execute("INSERT INTO tx_seq (a) VALUES ('d'), ('e') RETURNING id, a")
      ).rows();
      expect(txNext.map((r) => r.a)).toEqual(["d", "e"]);
      expect(Number(txNext[0]?.id)).toBeGreaterThanOrEqual(4);
      expect(Number(txNext[1]?.id)).toBeGreaterThan(Number(txNext[0]?.id));
      const txDistinct = (await c2.query("SELECT COUNT(DISTINCT id) AS n FROM tx_seq")).rows();
      expect(txDistinct).toEqual([{ n: 5 }]);

      const spNext = (
        await c2.execute("INSERT INTO sp_seq (a) VALUES ('four') RETURNING id, a")
      ).rows();
      expect(spNext[0]?.a).toBe("four");
      expect(Number(spNext[0]?.id)).toBeGreaterThanOrEqual(4);
      const spRows = (await c2.query("SELECT id, a FROM sp_seq ORDER BY id")).rows();
      expect(spRows.map((r) => r.a)).toEqual(["one", "three", "four"]);
    } finally {
      await c2.close();
    }
  });
});
