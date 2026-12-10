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

it("native trigger route: unsupported column type (VARCHAR) after bad earlier column reports 0A000 instead of 22P02", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"]) {
      await db.execute(`CREATE TABLE ${prefix}_aud (id INT)`);
      await db.execute(`CREATE TABLE ${prefix}_trv (id INT PRIMARY KEY, v VARCHAR(5))`);
      await db.execute(
        `CREATE TRIGGER ${prefix}_trv_bi BEFORE INSERT ON ${prefix}_trv FOR EACH ROW BEGIN INSERT INTO ${prefix}_aud VALUES (NEW.id); END`,
      );
    }
    const expected = await outcome(
      db.execute("INSERT INTO sql_trv (id, v) VALUES ($1, $2)", ["not-an-int", "hi"]),
    );
    const actual = await outcome(db.insert("batch_trv", [{ id: "not-an-int", v: "hi" }]));
    expect(expected).toEqual({ code: "MINNOW_PARAMETER_BIND", state: "22P02" });
    expect(actual).toEqual(expected);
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
