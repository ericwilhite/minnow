/**
 * Adversarial review of abc2ad07 (branch f1-batch-insert) against the parameterized SQL INSERT
 * route: every test asserts the SQL INSERT outcome and fails on abc2ad07 where a batch diverges
 * or violates a type invariant.
 */
import { expect, it } from "vitest";
import type { Param, Result } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { WireInputColumn } from "../owner/frame.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import { column, tableInput } from "../write/test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";

class RawClient extends MinnowDatabaseClient {
  raw(
    table: string,
    names: string[],
    columns: WireInputColumn[],
    rowCount: number,
    op: "insert" | "upsert" = "insert",
  ): Promise<Result> {
    return this.request({
      t: "write",
      session: this.session,
      table,
      op,
      names,
      columns,
      rowCount,
      returning: null,
      ignoreConflicts: false,
      result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
    });
  }
}

type Outcome =
  | { readonly ok: number | null }
  | { readonly error: string; readonly state: unknown; readonly message: string };

async function outcome(work: Promise<unknown>): Promise<Outcome> {
  try {
    const result = (await work) as { affectedRows?: number | null } | undefined;
    return { ok: result?.affectedRows ?? null };
  } catch (error) {
    const e = error as { name?: string; code?: string; sqlState?: unknown; message?: string };
    return { error: e.code ?? e.name ?? "", state: e.sqlState, message: e.message ?? "" };
  }
}

function norm(value: unknown): unknown {
  if (typeof value === "number" && Object.is(value, -0)) return "-0";
  return value;
}

it("BIGINT -0 leaks into safe Float64Array and stores -0 via generated columns, upserts, and triggers", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    // 1. Generated DOUBLE PRECISION and REAL columns on insert (row object and Float64Array).
    for (const name of ["g_sql", "g_row", "g_f64"])
      await db.execute(
        `CREATE TABLE ${name} (id INT PRIMARY KEY, b BIGINT, gf DOUBLE PRECISION GENERATED ALWAYS AS (b::double precision) STORED, gr REAL GENERATED ALWAYS AS (b::real) STORED)`,
      );
    await db.execute("INSERT INTO g_sql (id, b) VALUES ($1, $2)", [1, -0]);
    await db.insert("g_row", [{ id: 1, b: -0 }]);
    await db.insert("g_f64", {
      columns: { id: Int32Array.of(1), b: Float64Array.of(-0) },
    });
    const readGen = async (table: string) =>
      (await db.query(`SELECT id, b, gf, gf::text, gr, gr::text FROM ${table}`))
        .tuples()
        .map((row) => row.map(norm));
    const expectedGen = await readGen("g_sql");
    expect(expectedGen).toEqual([[1, 0n, 0, "0", 0, "0"]]);
    expect(await readGen("g_row")).toEqual(expectedGen);
    expect(await readGen("g_f64")).toEqual(expectedGen);

    // 2. Upsert updating BIGINT to -0 recomputes generated column from -0.
    await db.execute("INSERT INTO g_sql (id, b) VALUES (2, 5)");
    await db.execute("INSERT INTO g_row (id, b) VALUES (2, 5)");
    await db.execute(
      "INSERT INTO g_sql (id, b) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET b = EXCLUDED.b",
      [2, -0],
    );
    await db.upsert("g_row", [{ id: 2, b: -0 }]);
    expect(await readGen("g_row")).toEqual(await readGen("g_sql"));

    // 3. BEFORE INSERT and AFTER INSERT triggers observe NEW.b as -0.
    for (const timing of ["BEFORE", "AFTER"] as const) {
      const tag = timing.toLowerCase();
      for (const prefix of ["sql", "batch"] as const) {
        await db.execute(`CREATE TABLE ${prefix}_${tag}_log (x DOUBLE PRECISION)`);
        await db.execute(`CREATE TABLE ${prefix}_${tag}_src (id INT, b BIGINT)`);
        await db.execute(
          `CREATE TRIGGER tr_${prefix}_${tag} ${timing} INSERT ON ${prefix}_${tag}_src FOR EACH ROW BEGIN INSERT INTO ${prefix}_${tag}_log VALUES (NEW.b::double precision); END`,
        );
      }
      await db.execute(`INSERT INTO sql_${tag}_src (id, b) VALUES ($1, $2)`, [1, -0]);
      await db.insert(`batch_${tag}_src`, [{ id: 1, b: -0 }]);
      const sqlLog = (await db.query(`SELECT x, x::text FROM sql_${tag}_log`))
        .tuples()
        .map((row) => row.map(norm));
      const batchLog = (await db.query(`SELECT x, x::text FROM batch_${tag}_log`))
        .tuples()
        .map((row) => row.map(norm));
      expect(sqlLog, timing).toEqual([[0, "0"]]);
      expect(batchLog, timing).toEqual(sqlLog);
    }
  } finally {
    await owner.close();
  }
});

it("native trigger route runs sizeInput before checkParameterType: unsupported types report 22021/22023/53200 instead of 0A000", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE tr_aud (id INT)");
    const types = [
      "VARCHAR(5)",
      "CHAR(5)",
      "CHAR",
      "TIME",
      "INTERVAL",
      "JSON",
      "JSONB",
      "UUID",
      "INT[]",
    ] as const;
    for (const [i, type] of types.entries()) {
      await db.execute(`CREATE TABLE plain_${String(i)} (id INT, v ${type})`);
      await db.execute(`CREATE TABLE trig_${String(i)} (id INT, v ${type})`);
      await db.execute(
        `CREATE TRIGGER trig_${String(i)}_bi BEFORE INSERT ON trig_${String(i)} FOR EACH ROW BEGIN INSERT INTO tr_aud VALUES (NEW.id); END`,
      );
    }
    const oversized = "a".repeat(26_000_000);
    const cases: ReadonlyArray<readonly [string, Param, Param]> = [
      ["NUL byte", "x\0", null],
      ["undefined cell", undefined as unknown as Param, null],
      ["over memory cap", 1, oversized],
    ];
    for (const [i, type] of types.entries()) {
      for (const [label, id, v] of cases) {
        const expected = await outcome(
          db.execute(`INSERT INTO plain_${String(i)} (id, v) VALUES ($1, $2)`, [id, v]),
        );
        expect(expected, `${type} ${label}`).toMatchObject({
          error: "MINNOW_UNSUPPORTED_PLAN",
          state: "0A000",
        });
        expect(
          await outcome(db.insert(`trig_${String(i)}`, [{ id, v }])),
          `${type} ${label}`,
        ).toEqual(expected);
      }
    }
  } finally {
    await owner.close();
  }
});

it("single-row 2 MiB BYTEA batch refuses with 53200 at 24 MiB cap while SQL INSERT succeeds", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const name of ["by_sql", "by_batch"])
      await owner.core.change({
        kind: "createTable",
        table: tableInput(name, [
          column("id", { kind: "int32", bits: 32 }, false),
          column("b", { kind: "bytes" }),
        ]),
      });
    const payload = new Uint8Array(2_000_000).fill(0x41);
    const sqlOut = await outcome(
      db.execute("INSERT INTO by_sql (id, b) VALUES ($1, $2)", [1, payload]),
    );
    const batchOut = await outcome(db.insert("by_batch", [{ id: 1, b: payload }]));
    expect(sqlOut).toEqual({ ok: 1 });
    expect(batchOut).toEqual(sqlOut);
  } finally {
    await owner.close();
  }
});

it("raw utf8 out-of-bounds offsets overcharge sizeInput and refuse with 53200 where SQL succeeds", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  const enc = new TextEncoder();
  try {
    await db.execute("CREATE TYPE mood AS ENUM ('ok')");
    await db.execute(
      "CREATE TABLE oob_t (n NUMERIC, r REAL, d DATE, ts TIMESTAMP, e mood, s TEXT)",
    );
    for (const [col, sample] of [
      ["n", "123"],
      ["r", "1.5"],
      ["d", "2026-01-02"],
      ["ts", "2026-01-02 00:00:00"],
      ["e", "ok"],
      ["s", "hi"],
    ] as const) {
      const sqlOut = await outcome(db.execute(`INSERT INTO oob_t (${col}) VALUES ($1)`, [sample]));
      const batchOut = await outcome(
        db.raw(
          "oob_t",
          [col],
          [
            {
              kind: "utf8",
              bytes: enc.encode(sample),
              offsets: Int32Array.of(0, 25_000_000),
              validity: null,
            },
          ],
          1,
        ),
      );
      expect(sqlOut, `oob ${col}`).toEqual({ ok: 1 });
      expect(batchOut, `oob ${col}`).toEqual(sqlOut);
    }
  } finally {
    await owner.close();
  }
});

it("raw utf8 descending and negative offsets corrupt sizeInput byte accounting against SQL", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  const enc = new TextEncoder();
  try {
    // 1. Descending offsets produce negative sizeInput bytes, masking a 30 MiB row 1 cap refusal behind row 2's NUL byte.
    await db.execute("CREATE TABLE desc_sql (a TEXT, b TEXT, c TEXT)");
    await db.execute("CREATE TABLE desc_batch (a TEXT, b TEXT, c TEXT)");
    const s15 = "x".repeat(15_000_000);
    const descSql = await outcome(
      db.execute("INSERT INTO desc_sql (a, b, c) VALUES ($1, $2, $3), ($4, $5, $6)", [
        "",
        s15,
        s15,
        "x\0",
        "",
        "",
      ]),
    );
    const descBatch = await outcome(
      db.raw(
        "desc_batch",
        ["a", "b", "c"],
        [
          {
            kind: "utf8",
            bytes: enc.encode("x\0"),
            offsets: Int32Array.of(100_000_000, 0, 2),
            validity: null,
          },
          { kind: "values", values: [s15, ""] },
          { kind: "values", values: [s15, ""] },
        ],
        2,
      ),
    );
    expect(descSql).toMatchObject({ error: "MINNOW_MEMORY_ADMISSION", state: "53200" });
    expect(descBatch).toMatchObject({ error: "MINNOW_MEMORY_ADMISSION", state: "53200" });

    // 2. Negative end offset [0, -1] on a 2 MiB buffer undercharges sizeInput to 511 bytes, failing with 53200 where SQL succeeds.
    await db.execute("CREATE TABLE neg_sql (a TEXT)");
    await db.execute("CREATE TABLE neg_batch (a TEXT)");
    const buf2 = new Uint8Array(2_000_001).fill(0x61);
    const negSql = await outcome(
      db.execute("INSERT INTO neg_sql (a) VALUES ($1)", ["a".repeat(2_000_000)]),
    );
    const negBatch = await outcome(
      db.raw(
        "neg_batch",
        ["a"],
        [{ kind: "utf8", bytes: buf2, offsets: Int32Array.of(0, -1), validity: null }],
        1,
      ),
    );
    expect(negSql).toEqual({ ok: 1 });
    expect(negBatch).toEqual(negSql);
  } finally {
    await owner.close();
  }
});

it("raw utf8 invalid UTF-8 bytes bypass sizeInput and throw untyped ERR_ENCODING_INVALID_ENCODED_DATA", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE bad_utf8 (a TEXT, b INT)");
    const badUtf8 = await outcome(
      db.raw(
        "bad_utf8",
        ["a", "b"],
        [
          {
            kind: "utf8",
            bytes: Uint8Array.of(0x61, 0xff),
            offsets: Int32Array.of(0, 1, 2),
            validity: null,
          },
          { kind: "values", values: ["not-an-int", 1] },
        ],
        2,
      ),
    );
    expect(badUtf8).toMatchObject({ error: "MINNOW_PARAMETER_BIND", state: "22021" });
  } finally {
    await owner.close();
  }
});
