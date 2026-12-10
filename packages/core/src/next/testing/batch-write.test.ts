/**
 * Client batch writes (`insert`, `upsert`) are the INSERT plan over the client's rows
 * (exec/input-relation.ts). Law: a batch of rows has the effect and the outcome of the
 * parameterized multi-row INSERT of the same values (upsert: `INSERT … ON CONFLICT (pk) DO UPDATE
 * SET` each supplied non-key column `= EXCLUDED`), whose parameters PostgreSQL types as their
 * target columns: the same rows, defaults, generated values, CHECK/NOT NULL/key/foreign-key
 * refusals, trigger effects, SQLSTATE, and transaction state afterwards.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import type { ColumnarInput, Param, SqlExecutor } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { Governor } from "../memory/governor.js";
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

const COLUMNS = ["id", "small", "big", "n", "f", "s", "b", "d", "p"] as const;
type Column = (typeof COLUMNS)[number];

/**
 * Values each column may receive: accepted forms, other accepted spellings, and refusals. The
 * first `CLEAN[column]` of each are accepted, so a clean history reaches the key and row rules.
 */
const VALUES: Record<Column, readonly Param[]> = {
  id: [1, 2, 3, 4, 5, 6, -1, "4", "x", 2.5, null],
  small: [7, null, 40_000, "8"],
  big: [9, 2n ** 60n, 2 ** 53 + 2, "9007199254740993", null],
  n: [1.5, "12.345", "99999", "abc", 3n, null],
  f: [1.25, null, -0.5, "2.5", "nan", true],
  s: ["a", "b", "x\0y", 5, null],
  b: [true, false, "t", null],
  d: ["2024-02-29", "bad", null],
  p: [1, 9, 2, null],
};
const CLEAN: Record<Column, number> = {
  id: 6,
  small: 2,
  big: 2,
  n: 2,
  f: 3,
  s: 2,
  b: 2,
  d: 1,
  p: 2,
};

function schema(prefix: string, fk: boolean, unique: boolean, triggers: boolean): string[] {
  const t = `${prefix}_t`;
  return [
    `CREATE TABLE ${prefix}_parent(id INT PRIMARY KEY)`,
    `INSERT INTO ${prefix}_parent VALUES (1), (2)`,
    `CREATE TABLE ${prefix}_audit(phase TEXT, id INT, s TEXT)`,
    `CREATE TABLE ${t}(id INT PRIMARY KEY CHECK (id > 0), small SMALLINT, big BIGINT,
      n NUMERIC(6,2), f DOUBLE PRECISION, s TEXT DEFAULT 'dflt', b BOOLEAN NOT NULL DEFAULT true,
      d DATE, p INT${fk ? ` REFERENCES ${prefix}_parent(id)` : ""},
      g INT GENERATED ALWAYS AS (id * 2) STORED)`,
    ...(unique ? [`CREATE UNIQUE INDEX ${prefix}_s ON ${t}(s)`] : []),
    // Rows an upsert can conflict with.
    `INSERT INTO ${t}(id, s) VALUES (1, 'one'), (2, 'two')`,
    ...(triggers
      ? [
          `CREATE TRIGGER ${prefix}_before BEFORE INSERT ON ${t} FOR EACH ROW BEGIN INSERT INTO ${prefix}_audit VALUES ('B', NEW.id, NEW.s); END`,
          `CREATE TRIGGER ${prefix}_after AFTER INSERT ON ${t} FOR EACH ROW BEGIN INSERT INTO ${prefix}_audit VALUES ('A', NEW.id, NEW.s); END`,
          `CREATE TRIGGER ${prefix}_update AFTER UPDATE ON ${t} FOR EACH ROW BEGIN INSERT INTO ${prefix}_audit VALUES ('U', NEW.id, NEW.s); END`,
        ]
      : []),
  ];
}

/** The rows as the client's columnar input: typed arrays where every value allows one. */
function columnar(names: readonly Column[], rows: ReadonlyArray<readonly Param[]>): ColumnarInput {
  const columns: Record<string, ColumnarInput["columns"][string]> = {};
  names.forEach((name, c) => {
    const values = rows.map((row) => row[c] ?? null);
    const present = values.filter((value) => value !== null);
    const validity = Uint8Array.from({ length: Math.ceil(values.length / 8) }, (_, byte) =>
      values
        .slice(byte * 8, byte * 8 + 8)
        .reduce<number>((bits, value, bit) => (value === null ? bits : bits | (1 << bit)), 0),
    );
    const typed = (array: Int32Array | Float64Array) =>
      present.length === values.length ? array : { values: array, validity };
    if (present.every((value) => Number.isInteger(value) && Math.abs(value as number) < 2 ** 31))
      columns[name] = typed(Int32Array.from(values, (value) => (value ?? 0) as number));
    else if (present.every((value) => typeof value === "number"))
      columns[name] = typed(Float64Array.from(values, (value) => (value ?? 0) as number));
    else columns[name] = values;
  });
  return { columns };
}

async function dump(db: SqlExecutor, prefix: string): Promise<unknown> {
  const t = await db.query(`SELECT * FROM ${prefix}_t ORDER BY id`);
  const audit = await db.query(`SELECT * FROM ${prefix}_audit ORDER BY phase, id, s`);
  return { t: t.tuples(), audit: audit.tuples() };
}

/** What the committed seeds reach together (checked after the last seed). */
const reached = new Set<string>();
const seeds = seedsFor("next-batch-write-insert", [0xba01, 0xba02, 0xba03]);
for (const seed of seeds)
  it(`batch insert and upsert match parameterized INSERT (${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          op: fc.constantFrom("insert" as const, "upsert" as const),
          fk: fc.boolean(),
          unique: fc.boolean(),
          triggers: fc.boolean(),
          mode: fc.constantFrom("autocommit" as const, "transaction" as const, "readOnly" as const),
          columnar: fc.boolean(),
          clean: fc.boolean(),
          check: fc.boolean(),
          names: fc.subarray([...COLUMNS], { minLength: 1 }),
          rows: fc.array(fc.array(fc.nat(), { minLength: 9, maxLength: 9 }), {
            minLength: 1,
            maxLength: 6,
          }),
        }),
        async (history) => {
          const names: Column[] =
            history.op === "upsert" || history.clean
              ? ["id", ...history.names.filter((name) => name !== "id")]
              : history.names;
          const set = names.filter((name) => name !== "id");
          if (history.op === "upsert" && set.length === 0) return;
          const rows = history.rows.map((picks, r) =>
            names.map((name, c) => {
              // The CHECK (id > 0) refusal, in the last row.
              if (name === "id" && history.check && r === history.rows.length - 1) return -1;
              // Clean ids are new and distinct, but a third of them repeat key 1 (23505, or
              // an upsert's update).
              if (name === "id" && history.clean) return (picks[c] ?? 0) % 3 === 1 ? 1 : 10 + r;
              const pool = VALUES[name];
              const size = history.clean ? CLEAN[name] : pool.length;
              return pool[(picks[c] ?? 0) % size] ?? null;
            }),
          );
          const owner = await publicOwner();
          const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
          try {
            for (const prefix of ["sql", "batch"])
              for (const statement of schema(prefix, history.fk, history.unique, history.triggers))
                await db.execute(statement);
            const text = `INSERT INTO sql_t (${names.join(", ")}) VALUES ${rows
              .map(
                (_, r) =>
                  `(${names.map((_, c) => `$${String(r * names.length + c + 1)}`).join(", ")})`,
              )
              .join(", ")}${
              history.op === "upsert"
                ? ` ON CONFLICT (id) DO UPDATE SET ${set.map((name) => `${name} = EXCLUDED.${name}`).join(", ")}`
                : ""
            }`;
            const input = history.columnar
              ? columnar(names, rows)
              : rows.map((row) =>
                  Object.fromEntries(names.map((name, c) => [name, row[c] ?? null])),
                );
            const write = (tx: SqlExecutor, sql: boolean) =>
              sql
                ? tx.execute(text, rows.flat())
                : history.op === "insert"
                  ? tx.insert("batch_t", input)
                  : tx.upsert("batch_t", input);
            const run = async (sql: boolean) => {
              if (history.mode === "autocommit") return { write: await outcome(write(db, sql)) };
              let written: Outcome | null = null,
                after: Outcome | null = null;
              const committed = await outcome(
                db
                  .transaction(
                    async (tx) => {
                      written = await outcome(write(tx, sql));
                      // A failed statement aborts the transaction (25P02 until it ends).
                      after = await outcome(tx.query("SELECT 1"));
                    },
                    { readOnly: history.mode === "readOnly" },
                  )
                  .then(() => ({ affectedRows: null })),
              );
              return { write: written, after, committed };
            };
            const expected = await run(true);
            const actual = await run(false);
            expect(actual).toEqual(expected);
            expect(await dump(db, "batch")).toEqual(await dump(db, "sql"));
            const written = expected.write;
            if (written !== null)
              reached.add(`${history.op} ${"ok" in written ? "ok" : String(written.state)}`);
          } finally {
            await owner.close();
          }
        },
      ),
      { seed, numRuns: 60 },
    );
  });

it("the committed seeds reach success and each refusal for both operations", () => {
  if (process.env.MINNOW_SEED !== undefined) return;
  const codes = new Set([...reached].map((label) => label.split(" ")[1]));
  for (const label of ["insert ok", "upsert ok", "insert 22P02", "upsert 22P02"])
    expect(reached).toContain(label);
  for (const code of [
    "22003",
    "22021",
    "22023",
    "23502",
    "23503",
    "23505",
    "23514",
    "25006",
    "0A000",
  ])
    expect(codes).toContain(code);
});

it("matches INSERT across execution batches: values, and which refusal a long load reports", async () => {
  const owner = await publicOwner({ capBytes: 128 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"])
      await db.execute(
        `CREATE TABLE ${prefix}_m (id INT PRIMARY KEY, k INT, s TEXT, f DOUBLE PRECISION)`,
      );
    const count = 5000; // three execution batches of at most 2,048 rows
    const ids = Int32Array.from({ length: count }, (_, i) => i);
    const k = Int32Array.from({ length: count }, (_, i) => i * 7);
    const f = Float64Array.from({ length: count }, (_, i) => i / 3);
    const validity = Uint8Array.from({ length: Math.ceil(count / 8) }, (_, byte) =>
      byte % 3 === 0 ? 0x5a : 0xff,
    );
    const s = Array.from({ length: count }, (_, i) => (i % 11 === 0 ? null : `v${String(i)}`));
    const sqlRows = (rows: ReadonlyArray<readonly Param[]>, table: string) =>
      db.transaction(async (tx) => {
        for (let start = 0; start < rows.length; start += 1000) {
          const chunk = rows.slice(start, start + 1000);
          await tx.execute(
            `INSERT INTO ${table} VALUES ${chunk.map((_, r) => `($${String(4 * r + 1)}, $${String(4 * r + 2)}, $${String(4 * r + 3)}, $${String(4 * r + 4)})`).join(", ")}`,
            chunk.flat(),
          );
        }
      });
    const valid = (i: number) => (((validity[i >>> 3] ?? 0) >> (i & 7)) & 1) === 1;
    await sqlRows(
      Array.from({ length: count }, (_, i) => [
        i,
        k[i] ?? 0,
        s[i] ?? null,
        valid(i) ? (f[i] ?? 0) : null,
      ]),
      "sql_m",
    );
    expect(
      (await db.insert("batch_m", { columns: { id: ids, k, s, f: { values: f, validity } } }))
        .affectedRows,
    ).toBe(count);
    const all = (table: string) => db.query(`SELECT * FROM ${table} ORDER BY id`);
    expect((await all("batch_m")).tuples()).toEqual((await all("sql_m")).tuples());
    // A NUL in the last batch outranks a bad integer in the first: INSERT sizes every value
    // (presence, encoding) before it converts any.
    const bad = Array.from({ length: count }, (_, i) => ({
      id: count + i,
      k: i === 3 ? "x" : i,
      s: i === count - 2 ? "a\0b" : "t",
      f: null,
    }));
    const sql = await outcome(
      db.execute(
        `INSERT INTO sql_m VALUES ${bad
          .slice(0, 4)
          .concat(bad.slice(-2))
          .map(
            (_, r) =>
              `($${String(4 * r + 1)}, $${String(4 * r + 2)}, $${String(4 * r + 3)}, $${String(4 * r + 4)})`,
          )
          .join(", ")}`,
        bad
          .slice(0, 4)
          .concat(bad.slice(-2))
          .flatMap((row) => [row.id, row.k, row.s, row.f]),
      ),
    );
    expect(sql).toEqual({ code: "MINNOW_PARAMETER_BIND", state: "22021" });
    expect(await outcome(db.insert("batch_m", bad))).toEqual(sql);
    expect(await outcome(db.insert("batch_m", bad.slice(0, -2)))).toEqual({
      code: "MINNOW_PARAMETER_BIND",
      state: "22P02",
    });
    expect((await db.query("SELECT count(*) FROM batch_m")).tuples()).toEqual([[count]]);
  } finally {
    await owner.close();
  }
});

it("charges a batch one batch at a time and funds a large value as INSERT does", async () => {
  const held = new Map<string, { now: number; peak: number }>();
  Governor.observeHoldings = (grant, delta) => {
    if (!/\/input#\d+\/minimum$/u.test(grant.label)) return;
    const entry = held.get(grant.label) ?? { now: 0, peak: 0 };
    entry.now += delta;
    entry.peak = Math.max(entry.peak, entry.now);
    held.set(grant.label, entry);
  };
  try {
    for (const capMiB of [32, 64]) {
      const owner = await publicOwner({ capBytes: capMiB << 20 });
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      try {
        await db.execute("CREATE TABLE w (id INT PRIMARY KEY, s TEXT, n NUMERIC(12,2))");
        const big = "y".repeat(5 << 20);
        const sql = await outcome(db.execute("INSERT INTO w VALUES ($1, $2, NULL)", [-2, big]));
        const batch = await outcome(db.insert("w", [{ id: -1, s: big, n: null }]));
        // A 5 MiB value needs about 17 MiB of reservation either way: refused at 32 MiB, beside
        // the write path's own minimum.
        expect(batch).toEqual(sql);
        expect(sql).toEqual(
          capMiB === 32 ? { code: "MINNOW_MEMORY_ADMISSION", state: "53200" } : { ok: 1 },
        );
        if (capMiB === 32) continue;
        const wide = "x".repeat(2000);
        const rows = Array.from({ length: 6000 }, (_, i) => ({
          id: i,
          s: `${wide}${String(i)}`,
          n: i / 4,
        }));
        expect((await db.insert("w", rows)).affectedRows).toBe(6000);
        expect((await db.query("SELECT count(*), sum(n) FROM w")).tuples()).toEqual([
          [6002, "4499250.00"],
        ]);
        const large = await db.query("SELECT id, s FROM w WHERE id < 0 ORDER BY id");
        expect(large.tuples().map(([id, value]) => [id, (value as string).length])).toEqual([
          [-2, 5 << 20],
          [-1, 5 << 20],
        ]);
      } finally {
        await owner.close();
      }
    }
    // Each execution held about one batch (1 MiB of rows), never its whole 12 MiB input, and
    // returned it all.
    expect(held.size).toBe(2);
    for (const entry of held.values()) {
      expect(entry.peak).toBeLessThan(1.5 * 2 ** 20);
      expect(entry.now).toBe(0);
    }
  } finally {
    Governor.observeHoldings = null;
  }
});

it("cancels like INSERT: the caller's reason, nothing written, the input's grant returned", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const live = new Map<string, number>();
  let admitted: () => void = () => undefined;
  Governor.observeHoldings = (grant, delta) => {
    if (!grant.label.includes("/input#")) return;
    live.set(grant.label, (live.get(grant.label) ?? 0) + delta);
    if (delta > 0) admitted();
  };
  try {
    await db.execute("CREATE TABLE c (id INT PRIMARY KEY, s TEXT)");
    const rows = Array.from({ length: 200_000 }, (_, i) => ({ id: i, s: `row ${String(i)}` }));
    for (const transaction of [false, true]) {
      const stop = new AbortController();
      const reason = new Error("stop the load");
      const converting = new Promise<void>((resolve) => (admitted = resolve));
      const write = transaction
        ? db.transaction(async (tx) => {
            await tx.insert("c", rows, { signal: stop.signal });
          })
        : db.insert("c", rows, { signal: stop.signal });
      // Abort once the owner has admitted the input relation's grant and is converting rows.
      await converting;
      stop.abort(reason);
      await expect(write).rejects.toBe(reason);
      expect((await db.query("SELECT count(*) FROM c")).tuples()).toEqual([[0]]);
    }
    // One input relation per cancelled execution admitted its minimum, and every grant
    // (minimum and progress lane) went back.
    expect([...live.keys()].filter((label) => label.endsWith("/minimum"))).toHaveLength(2);
    for (const amount of live.values()) expect(amount).toBe(0);
    expect((await db.insert("c", rows.slice(0, 10))).affectedRows).toBe(10);
  } finally {
    Governor.observeHoldings = null;
    await owner.close();
  }
});
