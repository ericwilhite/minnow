/** Client batch writes and parameterized INSERT through the public owner, including native
 * row triggers, bounded text assignments and single-row memory admission. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { BATCH_TRIGGER_WIDTH_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { Param } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { column, tableInput } from "../write/test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";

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

it("triggered SQL and batch size values before refusing an unsupported binding", async () => {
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
    ];
    const cases: ReadonlyArray<readonly [string, Param, Param]> = [
      ["22021", "x\0", null],
      ["22023", undefined as unknown as Param, null],
      ["53200", 1, "a".repeat(26_000_000)],
    ];
    for (const [i, type] of types.entries()) {
      const table = `trig_${String(i)}`;
      await db.execute(`CREATE TABLE ${table} (id INT, v ${type})`);
      await db.execute(
        `CREATE TRIGGER ${table}_bi BEFORE INSERT ON ${table} FOR EACH ROW BEGIN INSERT INTO tr_aud VALUES (NEW.id); END`,
      );
      for (const [state, id, v] of cases) {
        const expected = await outcome(db.execute(`INSERT INTO ${table} VALUES ($1, $2)`, [id, v]));
        expect(expected, type).toMatchObject({ state });
        if (!("error" in expected)) throw new Error("expected SQL refusal");
        expect.soft(await outcome(db.insert(table, [{ id, v }])), type).toEqual({
          ...expected,
          message:
            state === "53200"
              ? expected.message
              : `column "id", row 1: ${expected.message.replace(/^\$1: /u, "")}`,
        });
      }
      expect((await db.query(`SELECT count(*) FROM ${table}`)).tuples()).toEqual([[0]]);
    }
    expect((await db.query("SELECT count(*) FROM tr_aud")).tuples()).toEqual([[0]]);
  } finally {
    await owner.close();
  }
});

for (const seed of seedsFor("next-batch-trigger-width", [15502, 15503]))
  it(`triggered inserts enforce text width in characters (seed ${String(seed)})`, async () => {
    const reach = createReach("triggered batch text width", BATCH_TRIGGER_WIDTH_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 2, max: 16 }),
        fc.constantFrom("a", "é", "🦦"),
        fc.integer({ min: 0, max: 3 }),
        async (width, character, validPrefix) => {
          reach.beginHistory();
          const owner = await publicOwner();
          const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
          try {
            await db.execute(`CREATE TABLE t (id INT, v VARCHAR(${String(width)}))`);
            await db.execute("CREATE TABLE audit (id INT)");
            await db.execute(
              "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN INSERT INTO audit VALUES (NEW.id); END",
            );
            const full = character.repeat(width);
            for (const route of ["sql", "batch"]) {
              const insert = (values: string[]) => {
                const rows = values.map((v, i) => ({ id: i + 1, v }));
                return route === "sql"
                  ? db.execute(
                      `INSERT INTO t VALUES ${rows.map((_, i) => `($${String(2 * i + 1)},$${String(2 * i + 2)})`).join(",")}`,
                      rows.flatMap(({ id, v }) => [id, v]),
                    )
                  : db.insert("t", rows);
              };
              expect(await outcome(insert(["hi"]))).toEqual({ ok: 1 });
              expect((await db.query("SELECT * FROM t")).tuples()).toEqual([[1, "hi"]]);
              expect((await db.query("SELECT * FROM audit")).tuples()).toEqual([[1]]);
              expect(await outcome(insert([full]))).toEqual({ ok: 1 });
              const refused = [...Array<string>(validPrefix).fill(full), full + character];
              expect(await outcome(insert(refused))).toMatchObject({ state: "22001" });
              expect((await db.query("SELECT v FROM t ORDER BY v")).tuples()).toEqual(
                [full, "hi"].sort().map((v) => [v]),
              );
              expect((await db.query("SELECT count(*) FROM audit")).tuples()).toEqual([[2]]);
              await db.execute("DELETE FROM t");
              await db.execute("DELETE FROM audit");
            }
            reach.reach(character.length === 2 ? "supplementary character" : "BMP character");
            reach.reach(validPrefix === 0 ? "first row refused" : "later row refused");
          } finally {
            await owner.close();
          }
        },
      ),
      {
        seed,
        numRuns: 10,
        examples: [
          [5, "🦦", 0],
          [2, "a", 2],
        ],
      },
    );
    reach.assertReached();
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
