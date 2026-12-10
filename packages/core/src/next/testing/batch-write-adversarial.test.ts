/**
 * Adversarial differential tests for client batch writes (`insert`, `upsert`) against
 * parameterized SQL `INSERT … VALUES ($1, …)` (and `ON CONFLICT (pk) DO UPDATE SET …`),
 * run side by side through `publicOwner`.
 *
 * Law: a batch has the outcome of the parameterized INSERT of the same values. Each case here
 * was a divergence an adversarial review found (PR #155): SQL converts every value before any
 * row runs, sizes and reserves values as parameters, checks presence and encoding before the
 * cap, and aborts or keeps the transaction's snapshot the same way.
 */
import { expect, it } from "vitest";
import type { Result } from "../owner/api.js";
import type { WireInputColumn } from "../owner/frame.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import type { Param } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Outcome = { readonly ok: number | null } | { readonly code: string; readonly state: unknown };

async function outcome(work: Promise<{ readonly affectedRows: number | null }>): Promise<Outcome> {
  try {
    return { ok: (await work).affectedRows };
  } catch (error) {
    const e = error as { code?: string; sqlState?: unknown; name?: string };
    return { code: e.code ?? e.name ?? "", state: e.sqlState };
  }
}

it("2,048-row boundary: NOT NULL in batch 1 masks conversion error (22P02) in batch 2", async () => {
  const owner = await publicOwner({ capBytes: 128 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(`CREATE TABLE ${prefix}_nn (id INT NOT NULL)`);
    const count = 2049;
    const rows: Param[][] = Array.from({ length: count }, (_, i) => [
      i === 0 ? null : i === 2048 ? "bad-int" : i,
    ]);
    const text = `INSERT INTO sql_nn(id) VALUES ${rows.map((_, i) => `($${String(i + 1)})`).join(",")}`;
    const expected = await outcome(db.execute(text, rows.flat()));
    const actual = await outcome(
      db.insert(
        "batch_nn",
        rows.map(([id]) => ({ id: id ?? null })),
      ),
    );
    expect(expected).toEqual({ code: "MINNOW_PARAMETER_BIND", state: "22P02" });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("2,048-row boundary on native trigger route: NOT NULL in batch 1 masks 22P02 in batch 2", async () => {
  const owner = await publicOwner({ capBytes: 128 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"]) {
      await db.execute(`CREATE TABLE ${prefix}_aud (id INT)`);
      await db.execute(`CREATE TABLE ${prefix}_trnn (id INT NOT NULL)`);
      await db.execute(
        `CREATE TRIGGER ${prefix}_trnn_bi BEFORE INSERT ON ${prefix}_trnn FOR EACH ROW BEGIN INSERT INTO ${prefix}_aud VALUES (NEW.id); END`,
      );
    }
    const count = 2049;
    const rows: Param[][] = Array.from({ length: count }, (_, i) => [
      i === 0 ? null : i === 2048 ? "bad-int" : i,
    ]);
    const text = `INSERT INTO sql_trnn(id) VALUES ${rows.map((_, i) => `($${String(i + 1)})`).join(",")}`;
    const expected = await outcome(db.execute(text, rows.flat()));
    const actual = await outcome(
      db.insert(
        "batch_trnn",
        rows.map(([id]) => ({ id: id ?? null })),
      ),
    );
    expect(expected).toEqual({ code: "MINNOW_PARAMETER_BIND", state: "22P02" });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("1 MiB batch boundary: CHECK in batch 1 masks 22P02 in batch 2 (insert and upsert)", async () => {
  const owner = await publicOwner({ capBytes: 128 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    const big = "a".repeat(1_100_000);
    for (const prefix of ["sql", "batch"])
      await db.execute(
        `CREATE TABLE ${prefix}_chk (id INT PRIMARY KEY CHECK (id > 0), s TEXT, k INT)`,
      );
    const sqlChkIns = await outcome(
      db.execute("INSERT INTO sql_chk (id, s, k) VALUES ($1, $2, $3), ($4, $5, $6)", [
        -1,
        big,
        1,
        2,
        "x",
        "bad-int",
      ]),
    );
    const batchChkIns = await outcome(
      db.insert("batch_chk", [
        { id: -1, s: big, k: 1 },
        { id: 2, s: "x", k: "bad-int" },
      ]),
    );
    const sqlChkUp = await outcome(
      db.execute(
        "INSERT INTO sql_chk (id, s, k) VALUES ($1, $2, $3), ($4, $5, $6) ON CONFLICT (id) DO UPDATE SET s = EXCLUDED.s, k = EXCLUDED.k",
        [-1, big, 1, 2, "x", "bad-int"],
      ),
    );
    const batchChkUp = await outcome(
      db.upsert("batch_chk", [
        { id: -1, s: big, k: 1 },
        { id: 2, s: "x", k: "bad-int" },
      ]),
    );
    const expected = { insert: sqlChkIns, upsert: sqlChkUp };
    expect(expected).toEqual({
      insert: { code: "MINNOW_PARAMETER_BIND", state: "22P02" },
      upsert: { code: "MINNOW_PARAMETER_BIND", state: "22P02" },
    });
    expect({ insert: batchChkIns, upsert: batchChkUp }).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("1 MiB batch boundary: GENERATED (10 / k) error in batch 1 masks 22P02 in batch 2", async () => {
  const owner = await publicOwner({ capBytes: 128 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    const big = "a".repeat(1_100_000);
    for (const prefix of ["sql", "batch"])
      await db.execute(
        `CREATE TABLE ${prefix}_gen (id INT PRIMARY KEY, s TEXT, k INT, g INT GENERATED ALWAYS AS (10 / k) STORED)`,
      );
    const expected = await outcome(
      db.execute("INSERT INTO sql_gen (id, s, k) VALUES ($1, $2, $3), ($4, $5, $6)", [
        1,
        big,
        0,
        2,
        "x",
        "bad-int",
      ]),
    );
    const actual = await outcome(
      db.insert("batch_gen", [
        { id: 1, s: big, k: 0 },
        { id: 2, s: "x", k: "bad-int" },
      ]),
    );
    expect(expected).toEqual({ code: "MINNOW_PARAMETER_BIND", state: "22P02" });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("1 MiB batch boundary: DEFAULT (1 / 0) in batch 1 masks 22P02 in batch 2 (insert and upsert)", async () => {
  const owner = await publicOwner({ capBytes: 128 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    const big = "a".repeat(1_100_000);
    for (const prefix of ["sql", "batch"])
      await db.execute(
        `CREATE TABLE ${prefix}_def (id INT PRIMARY KEY, s TEXT, k INT, boom INT DEFAULT (1 / 0))`,
      );
    const sqlIns = await outcome(
      db.execute("INSERT INTO sql_def (id, s, k) VALUES ($1, $2, $3), ($4, $5, $6)", [
        1,
        big,
        10,
        2,
        "x",
        "bad-int",
      ]),
    );
    const batchIns = await outcome(
      db.insert("batch_def", [
        { id: 1, s: big, k: 10 },
        { id: 2, s: "x", k: "bad-int" },
      ]),
    );
    const sqlUp = await outcome(
      db.execute(
        "INSERT INTO sql_def (id, s, k) VALUES ($1, $2, $3), ($4, $5, $6) ON CONFLICT (id) DO UPDATE SET s = EXCLUDED.s, k = EXCLUDED.k",
        [1, big, 10, 2, "x", "bad-int"],
      ),
    );
    const batchUp = await outcome(
      db.upsert("batch_def", [
        { id: 1, s: big, k: 10 },
        { id: 2, s: "x", k: "bad-int" },
      ]),
    );
    const expected = { insert: sqlIns, upsert: sqlUp };
    expect(expected).toEqual({
      insert: { code: "MINNOW_PARAMETER_BIND", state: "22P02" },
      upsert: { code: "MINNOW_PARAMETER_BIND", state: "22P02" },
    });
    expect({ insert: batchIns, upsert: batchUp }).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("native trigger route: BEFORE INSERT trigger executes on batch 1 before batch 2 conversion (22P02)", async () => {
  const owner = await publicOwner({ capBytes: 128 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    const big = "a".repeat(1_100_000);
    for (const prefix of ["sql", "batch"]) {
      await db.execute(`CREATE TABLE ${prefix}_aud (id INT CHECK (id > 1))`);
      await db.execute(`CREATE TABLE ${prefix}_tr (id INT PRIMARY KEY, s TEXT, k INT)`);
      await db.execute(
        `CREATE TRIGGER ${prefix}_tr_bi BEFORE INSERT ON ${prefix}_tr FOR EACH ROW BEGIN INSERT INTO ${prefix}_aud VALUES (NEW.id); END`,
      );
    }
    const expected = await outcome(
      db.execute("INSERT INTO sql_tr (id, s, k) VALUES ($1, $2, $3), ($4, $5, $6)", [
        1,
        big,
        10,
        2,
        "x",
        "bad-int",
      ]),
    );
    const actual = await outcome(
      db.insert("batch_tr", [
        { id: 1, s: big, k: 10 },
        { id: 2, s: "x", k: "bad-int" },
      ]),
    );
    expect(expected).toEqual({ code: "MINNOW_PARAMETER_BIND", state: "22P02" });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("native trigger route at default cap: underestimated progress loan throws RangeError on NUMERIC, REAL, DATE, TIMESTAMP, and TEXT bigint", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"]) {
      await db.execute(`CREATE TABLE ${prefix}_aud (id INT)`);
      await db.execute(
        `CREATE TABLE ${prefix}_loan (id INT PRIMARY KEY, n NUMERIC, r REAL, d DATE, ts TIMESTAMP, s TEXT)`,
      );
      await db.execute(
        `CREATE TRIGGER ${prefix}_loan_bi BEFORE INSERT ON ${prefix}_loan FOR EACH ROW BEGIN INSERT INTO ${prefix}_aud VALUES (NEW.id); END`,
      );
    }
    const cases: ReadonlyArray<readonly [string, Param]> = [
      ["n", "0".repeat(150_000)],
      ["r", `${" ".repeat(200_000)}1.5`],
      ["d", `${" ".repeat(200_000)}2024-01-01`],
      ["ts", `${" ".repeat(200_000)}2024-01-01`],
      ["s", 10n ** 2_000_000n],
    ];
    const expected: Record<string, Outcome> = {};
    const actual: Record<string, Outcome> = {};
    for (const [idx, [col, val]] of cases.entries()) {
      const id = idx + 1;
      expected[col] = await outcome(
        db.execute(`INSERT INTO sql_loan (id, ${col}) VALUES ($1, $2)`, [id, val]),
      );
      actual[col] = await outcome(db.insert("batch_loan", [{ id, [col]: val }]));
    }
    expect(expected).toEqual({
      n: { ok: 1 },
      r: { ok: 1 },
      d: { ok: 1 },
      ts: { ok: 1 },
      s: { ok: 1 },
    });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("non-trigger route at small cap (22 MiB): NUMERIC '0'.repeat(80_000) throws RangeError instead of succeeding", async () => {
  const owner = await publicOwner({ capBytes: 22 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(`CREATE TABLE ${prefix}_n (id INT PRIMARY KEY, n NUMERIC)`);
    const zeroStr = "0".repeat(80_000);
    const expected = await outcome(
      db.execute("INSERT INTO sql_n (id, n) VALUES ($1, $2)", [1, zeroStr]),
    );
    const actual = await outcome(db.insert("batch_n", [{ id: 1, n: zeroStr }]));
    expect(expected).toEqual({ ok: 1 });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("DOUBLE PRECISION lenient scratch bypasses memory cap where SQL INSERT refuses with 53200", async () => {
  const owner = await publicOwner({ capBytes: 32 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(`CREATE TABLE ${prefix}_f (id INT PRIMARY KEY, f DOUBLE PRECISION)`);
    const val = `${" ".repeat(5_000_000)}1.5`;
    const expected = await outcome(
      db.execute("INSERT INTO sql_f (id, f) VALUES ($1, $2)", [1, val]),
    );
    const actual = await outcome(db.insert("batch_f", [{ id: 1, f: val }]));
    expect(expected).toEqual({ code: "MINNOW_MEMORY_ADMISSION", state: "53200" });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("small cap (32 MiB): memory admission runs before inputSizingRefusal (53200 instead of 22021)", async () => {
  const owner = await publicOwner({ capBytes: 32 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(`CREATE TABLE ${prefix}_cap (id INT PRIMARY KEY, s1 TEXT, s2 TEXT)`);
    const big = "y".repeat(5 << 20);
    const expected = await outcome(
      db.execute("INSERT INTO sql_cap (id, s1, s2) VALUES ($1, $2, $3)", [1, "a\0b", big]),
    );
    const actual = await outcome(db.insert("batch_cap", [{ id: 1, s1: "a\0b", s2: big }]));
    expect(expected).toEqual({ code: "MINNOW_PARAMETER_BIND", state: "22021" });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("small cap (24 MiB): 2 MiB single-row TEXT insert refuses with 53200 while SQL INSERT succeeds", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(`CREATE TABLE ${prefix}_big (id INT PRIMARY KEY, s TEXT)`);
    const big = "x".repeat(2 << 20);
    const expected = await outcome(
      db.execute("INSERT INTO sql_big (id, s) VALUES ($1, $2)", [1, big]),
    );
    const actual = await outcome(db.insert("batch_big", [{ id: 1, s: big }]));
    expect(expected).toEqual({ ok: 1 });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("row object undefined cell throws client TypeError and fails to abort the transaction", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(`CREATE TABLE ${prefix}_u (id INT PRIMARY KEY, s TEXT)`);
    const run = async (sql: boolean) => {
      let write: Outcome | null = null;
      let after: Outcome | null = null;
      const committed = await outcome(
        db
          .transaction(async (tx) => {
            write = await outcome(
              sql
                ? tx.execute("INSERT INTO sql_u (id, s) VALUES ($1, $2)", [
                    1,
                    undefined as unknown as Param,
                  ])
                : tx.insert("batch_u", [{ id: 1, s: undefined as unknown as Param }]),
            );
            after = await outcome(tx.query("SELECT 1"));
          })
          .then(() => ({ affectedRows: null })),
      );
      return { write, after, committed };
    };
    const expected = await run(true);
    const actual = await run(false);
    expect(expected).toEqual({
      write: { code: "MINNOW_PARAMETER_BIND", state: "22023" },
      after: { code: "MINNOW_IN_FAILED_TRANSACTION", state: "25P02" },
      committed: { code: "MINNOW_PARAMETER_BIND", state: "22023" },
    });
    expect(actual).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("aborted transaction scopeSignal is masked by client writeColumns TypeError on undefined cell", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(`CREATE TABLE ${prefix}_sig (id INT PRIMARY KEY, s TEXT)`);
    const run = async (sql: boolean) => {
      const ac = new AbortController();
      const reason = new Error("tx aborted");
      try {
        await db.transaction(
          async (tx) => {
            ac.abort(reason);
            if (sql)
              await tx.execute("INSERT INTO sql_sig (id, s) VALUES ($1, $2)", [
                1,
                undefined as unknown as Param,
              ]);
            else await tx.insert("batch_sig", [{ id: 1, s: undefined as unknown as Param }]);
          },
          { signal: ac.signal },
        );
        return "ok";
      } catch (error) {
        return error === reason ? "reason" : (error as Error).name;
      }
    };
    const expected = await run(true);
    const actual = await run(false);
    expect(expected).toBe("reason");
    expect(actual).toBe(expected);
  } finally {
    await owner.close();
  }
});

it("failed lowerWrite inside BEGIN READ ONLY; SAVEPOINT sp does not pin the snapshot", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE vis (id INT PRIMARY KEY)");
    await db.execute("INSERT INTO vis VALUES (1)");
    const run = async (sql: boolean, concurrentId: number) => {
      let seen: unknown = null;
      await db.transaction(
        async (tx) => {
          await tx.execute("SAVEPOINT sp");
          await outcome(
            sql
              ? tx.execute("INSERT INTO no_such_table (id) VALUES ($1)", [1])
              : tx.insert("no_such_table", [{ id: 1 }]),
          );
          await tx.execute("ROLLBACK TO SAVEPOINT sp");
          await db.execute("INSERT INTO vis VALUES ($1)", [concurrentId]);
          seen = (await tx.query("SELECT id FROM vis ORDER BY id")).tuples();
        },
        { readOnly: true },
      );
      return seen;
    };
    const sqlSeen = await run(true, 2);
    const batchSeen = await run(false, 3);
    expect(sqlSeen).toEqual([[1]]);
    expect(batchSeen).toEqual([[1], [2]]);
  } finally {
    await owner.close();
  }
});

it("native trigger route: a VARCHAR column refuses the batch before any value, as the plain route does", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE plain_trv (id INT PRIMARY KEY, v VARCHAR(5))");
    await db.execute("CREATE TABLE batch_aud (id INT)");
    await db.execute("CREATE TABLE batch_trv (id INT PRIMARY KEY, v VARCHAR(5))");
    await db.execute(
      "CREATE TRIGGER batch_trv_bi BEFORE INSERT ON batch_trv FOR EACH ROW BEGIN INSERT INTO batch_aud VALUES (NEW.id); END",
    );
    // The plain route refuses a VARCHAR(n) parameter when it prepares, before any value. (The
    // SQL trigger route binds strings into it unchecked, storing 'toolong' in a VARCHAR(5): a
    // separate defect of that route, which a batch does not copy.)
    const expected = await outcome(
      db.execute("INSERT INTO plain_trv (id, v) VALUES ($1, $2)", ["not-an-int", "hi"]),
    );
    expect(expected).toEqual({ code: "MINNOW_UNSUPPORTED_PLAN", state: "0A000" });
    for (const v of ["hi", "toolong", null, 123])
      expect(await outcome(db.insert("batch_trv", [{ id: "not-an-int", v }]))).toEqual(expected);
    expect((await db.query("SELECT count(*) FROM batch_trv")).tuples()).toEqual([[0]]);
  } finally {
    await owner.close();
  }
});

it("failed transaction (25P02): batch returning / ignoreConflicts report 0A000 instead of 25P02", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE ft (id INT PRIMARY KEY, s TEXT)");
    await db.execute("INSERT INTO ft VALUES (1, 'a')");
    const inFailed = async (
      fn: (tx: { execute: typeof db.execute; insert: typeof db.insert }) => Promise<Outcome>,
    ) => {
      let out: Outcome | null = null;
      await outcome(
        db
          .transaction(async (tx) => {
            await outcome(tx.execute("INSERT INTO ft VALUES (1, 'dup')"));
            out = await fn(tx);
          })
          .then(() => ({ affectedRows: null })),
      );
      return out;
    };
    const sqlRet = await inFailed((tx) =>
      outcome(tx.execute("INSERT INTO ft (id, s) VALUES ($1, $2) RETURNING id", [2, "b"])),
    );
    const batchRet = await inFailed((tx) =>
      outcome(tx.insert("ft", [{ id: 2, s: "b" }], { returning: ["id"] })),
    );
    const sqlIgn = await inFailed((tx) =>
      outcome(
        tx.execute("INSERT INTO ft (id, s) VALUES ($1, $2) ON CONFLICT DO NOTHING", [2, "b"]),
      ),
    );
    const batchIgn = await inFailed((tx) =>
      outcome(tx.insert("ft", [{ id: 2, s: "b" }], { ignoreConflicts: true })),
    );
    const expected = { returning: sqlRet, ignoreConflicts: sqlIgn };
    expect(expected).toEqual({
      returning: { code: "MINNOW_IN_FAILED_TRANSACTION", state: "25P02" },
      ignoreConflicts: { code: "MINNOW_IN_FAILED_TRANSACTION", state: "25P02" },
    });
    expect({ returning: batchRet, ignoreConflicts: batchIgn }).toEqual(expected);
  } finally {
    await owner.close();
  }
});

it("key-only upsert refuses as SQL ON CONFLICT DO UPDATE SET pk = EXCLUDED.pk does (42601)", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const failure = async (work: Promise<unknown>) => {
    try {
      await work;
      return null;
    } catch (error) {
      const e = error as { code?: string; sqlState?: unknown; message: string };
      return { code: e.code, state: e.sqlState, message: e.message };
    }
  };
  try {
    for (const prefix of ["sql", "batch"]) {
      await db.execute(`CREATE TABLE ${prefix}_pk (id INT PRIMARY KEY, v TEXT DEFAULT 'd')`);
      await db.execute(`INSERT INTO ${prefix}_pk VALUES (1, 'orig')`);
    }
    const expected = await failure(
      db.execute(
        "INSERT INTO sql_pk (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id",
        [1],
      ),
    );
    const actual = await failure(db.upsert("batch_pk", [{ id: 1 }, { id: 2 }]));
    expect(expected).toEqual({
      code: "MINNOW_PLANNING",
      state: "42601",
      message: "ON CONFLICT DO UPDATE cannot reassign the conflict key",
    });
    expect(actual).toEqual(expected);
    // Refused before any row is written: the new key 2 is absent and row 1 is unchanged.
    expect((await db.query("SELECT id, v FROM batch_pk ORDER BY id")).tuples()).toEqual([
      [1, "orig"],
    ]);
    // Supplying a non-key column still upserts.
    expect((await db.upsert("batch_pk", [{ id: 1, v: "new" }])).affectedRows).toBe(1);
  } finally {
    await owner.close();
  }
});

it("an upsert naming no column is not a key-only upsert: it inserts defaults or does nothing", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t (id INT DEFAULT 7 PRIMARY KEY, v TEXT DEFAULT 'default')");
    expect((await db.upsert("t", [])).affectedRows).toBe(0);
    expect((await db.upsert("t", { columns: {} })).affectedRows).toBe(0);
    expect((await db.upsert("t", [{}])).affectedRows).toBe(1);
    expect((await db.query("SELECT id, v FROM t")).tuples()).toEqual([[7, "default"]]);
    await db.execute("UPDATE t SET v = 'kept'");
    // A conflict on the default key updates nothing: there is no supplied column to set.
    expect((await db.upsert("t", [{}])).affectedRows).toBe(1);
    expect((await db.query("SELECT id, v FROM t")).tuples()).toEqual([[7, "kept"]]);
  } finally {
    await owner.close();
  }
});

class RawClient extends MinnowDatabaseClient {
  raw(
    table: string,
    names: string[],
    columns: WireInputColumn[],
    rowCount: number,
  ): Promise<Result> {
    return this.request({
      t: "write",
      session: this.session,
      table,
      op: "insert",
      names,
      columns,
      rowCount,
      returning: null,
      ignoreConflicts: false,
      result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
    });
  }
}

type RawOutcome =
  | { readonly ok: number | null }
  | { readonly error: unknown; readonly state: unknown; readonly message: string };

async function rawOutcome(work: Promise<unknown>): Promise<RawOutcome> {
  try {
    const result = (await work) as { affectedRows?: number | null } | undefined;
    return { ok: result?.affectedRows ?? null };
  } catch (error) {
    const e = error as { name?: string; code?: string; sqlState?: unknown; message?: string };
    return { error: e.code ?? e.name ?? "", state: e.sqlState, message: e.message ?? "" };
  }
}

it("a null raw utf8 slot's bytes are not reserved: it inserts as SQL's NULL does (Neon)", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE null_span_sql (id INT, s TEXT)");
    await db.execute("CREATE TABLE null_span_batch (id INT, s TEXT)");
    const sqlOut = await rawOutcome(
      db.execute("INSERT INTO null_span_sql (id, s) VALUES ($1, $2)", [1, null]),
    );
    // Row 0 is NULL (validity = 0) with valid ascending offsets within bytes.length.
    // sizeInput adds (offsets[r+1] - offsets[r]) to buildBytes without checking validity,
    // inflating the progress reservation by 20 MiB and failing with 53200.
    const batchOut = await rawOutcome(
      db.raw(
        "null_span_batch",
        ["id", "s"],
        [
          { kind: "i32", values: Int32Array.of(1), validity: null },
          {
            kind: "utf8",
            bytes: new Uint8Array(20_000_000),
            offsets: Int32Array.of(0, 20_000_000),
            validity: Uint32Array.of(0),
          },
        ],
        1,
      ),
    );
    expect(sqlOut).toEqual({ ok: 1 });
    expect(batchOut).toEqual(sqlOut);
  } finally {
    await owner.close();
  }
});

it("VARCHAR(5) and CHAR(5) refuse a batch with 0A000 as they refuse a parameter (Neon)", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"]) {
      await db.execute(`CREATE TABLE ${prefix}_vc (id INT, v VARCHAR(5), c CHAR(5))`);
      await db.execute(`CREATE TABLE ${prefix}_aud (id INT)`);
      await db.execute(`CREATE TABLE ${prefix}_vtr (id INT, v VARCHAR(5))`);
      await db.execute(
        `CREATE TRIGGER ${prefix}_vtr_bi BEFORE INSERT ON ${prefix}_vtr FOR EACH ROW BEGIN INSERT INTO ${prefix}_aud VALUES (NEW.id); END`,
      );
    }
    // SQL refuses VARCHAR(5)/CHAR(5) parameters with 0A000 whatever the value; so does a batch.
    const cases: ReadonlyArray<readonly [string, string, number, string | number | null]> = [
      ["ok string", "v", 1, "hi"],
      ["overlong string", "v", 2, "toolong"],
      ["null", "v", 3, null],
      ["number", "v", 4, 123],
      ["char", "c", 5, "hi"],
    ];
    for (const [label, col, id, val] of cases) {
      const sqlOut = await rawOutcome(
        db.execute(`INSERT INTO sql_vc (id, ${col}) VALUES ($1, $2)`, [id, val]),
      );
      const batchOut = await rawOutcome(db.insert("batch_vc", [{ id, [col]: val }]));
      expect(sqlOut, label).toMatchObject({ error: "MINNOW_UNSUPPORTED_PLAN", state: "0A000" });
      expect(batchOut, label).toEqual(sqlOut);
    }

    // The trigger route too.
    for (const [label, id, val] of [
      ["trigger null", 1, null],
      ["trigger number", 2, 123],
    ] as const) {
      const sqlOut = await rawOutcome(
        db.execute("INSERT INTO sql_vtr (id, v) VALUES ($1, $2)", [id, val]),
      );
      const batchOut = await rawOutcome(db.insert("batch_vtr", [{ id, v: val }]));
      expect(sqlOut, label).toMatchObject({ error: "MINNOW_UNSUPPORTED_PLAN", state: "0A000" });
      expect(batchOut, label).toEqual(sqlOut);
    }
  } finally {
    await owner.close();
  }
});

it("every type no parameter can take refuses a batch as it refuses a parameter", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    const types = ["VARCHAR(3)", "CHAR(3)", "TIME", "INTERVAL", "JSON", "JSONB", "UUID", "INT[]"];
    for (const [i, type] of types.entries())
      for (const prefix of ["sql", "batch"])
        await db.execute(`CREATE TABLE ${prefix}_${String(i)} (id INT, v ${type})`);
    for (const [i, type] of types.entries())
      for (const value of [null, "ab", 1]) {
        const label = `${type} ${JSON.stringify(value)}`;
        const sql = await rawOutcome(
          db.execute(`INSERT INTO sql_${String(i)} (id, v) VALUES ($1, $2)`, [1, value]),
        );
        expect(sql, label).toMatchObject({ error: "MINNOW_UNSUPPORTED_PLAN", state: "0A000" });
        expect(
          await rawOutcome(db.insert(`batch_${String(i)}`, [{ id: 1, v: value }])),
          label,
        ).toEqual(sql);
        // Also behind a value SQL would refuse later (a zero byte): the type refuses first.
        expect(
          await rawOutcome(
            db.insert(`batch_${String(i)}`, [
              { id: 1, v: value },
              { id: "x\0", v: null },
            ]),
          ),
          label,
        ).toEqual(
          await rawOutcome(
            db.execute(`INSERT INTO sql_${String(i)} (id, v) VALUES ($1, $2), ($3, $4)`, [
              1,
              value,
              "x\0",
              null,
            ]),
          ),
        );
      }
    for (const [i] of types.entries())
      expect((await db.query(`SELECT count(*) FROM batch_${String(i)}`)).tuples()).toEqual([[0]]);
  } finally {
    await owner.close();
  }
});

it("a raw client's malformed columns refuse with a TypeError and write nothing", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  const text = (offsets: ArrayLike<number>, bytes: Uint8Array = new TextEncoder().encode("abcd")) =>
    ({ kind: "utf8", bytes, offsets, validity: null }) as unknown as WireInputColumn;
  const shared = new Uint8Array(new SharedArrayBuffer(4));
  shared.set(new TextEncoder().encode("abcd"));
  // Each column has two rows. Without these checks a decode clamps or empties the slot, so a
  // descending, out-of-range or fractional offset would store a string the client never sent.
  const cases: ReadonlyArray<readonly [string, WireInputColumn]> = [
    ["descending offsets", text(Int32Array.of(0, 3, 2))],
    ["negative first offset", text(Int32Array.of(-1, 1, 2))],
    ["offset past the bytes", text(Int32Array.of(0, 2, 9))],
    ["fractional offsets", text(Float64Array.of(0, 1.5, 4))],
    ["NaN offset", text(Float64Array.of(0, Number.NaN, 4))],
    ["plain-array offsets", text([0, 2, 4])],
    ["shared bytes", text(Int32Array.of(0, 2, 4), shared)],
    [
      "i32 values in a Float64Array",
      {
        kind: "i32",
        values: Float64Array.of(1.5, 2),
        validity: null,
      } as unknown as WireInputColumn,
    ],
    [
      "validity in an Int32Array",
      {
        kind: "i32",
        values: Int32Array.of(1, 2),
        validity: Int32Array.of(3),
      } as unknown as WireInputColumn,
    ],
    [
      "bool values in shared memory",
      {
        kind: "bool",
        values: new Uint8Array(new SharedArrayBuffer(2)),
        validity: null,
      } as unknown as WireInputColumn,
    ],
    [
      "an unknown kind",
      { kind: "u8", values: Uint8Array.of(1, 2), validity: null } as unknown as WireInputColumn,
    ],
  ];
  try {
    await db.execute("CREATE TABLE raw_shape (s TEXT, n INT, b BOOL)");
    const outcomes: Record<string, unknown> = {};
    for (const [label, column] of cases) {
      const name = column.kind === "utf8" ? "s" : column.kind === "bool" ? "b" : "n";
      const out = await rawOutcome(db.raw("raw_shape", [name], [column], 2));
      outcomes[label] = "error" in out ? out.error : out;
    }
    expect(outcomes).toEqual(Object.fromEntries(cases.map(([label]) => [label, "TypeError"])));
    expect((await db.query("SELECT count(*) FROM raw_shape")).tuples()).toEqual([[0]]);
  } finally {
    await owner.close();
  }
});
