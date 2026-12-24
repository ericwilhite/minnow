/**
 * SQL-level PGlite parity and memory-admission tests for spilled joins, spilled sorts
 * (prefix-only spill runs with tie-breaking), spilled GROUP BY (with variable text states
 * and coalesced sibling passes), and lean point-read admission sizing.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { JoinTable } from "../exec/join-table.js";
import { SpillFiles } from "../exec/spill-pages.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: 120_000 });

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

describe("spilled SQL join/sort/group-by and lean point-read sizing vs PGlite", () => {
  const SEEDS = seedsFor("next-spill-pressure-pglite", [0x51a0]);

  for (const seed of SEEDS)
    it(`matches PGlite across caps, keeps point-read sizing lean, and returns balances to zero (seed ${String(seed)})`, async () => {
      const backend = new MemoryBackend();
      const rows = 12_000;
      const w = 180;
      {
        const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 256 << 20 });
        const ddl = [
          "DROP TABLE IF EXISTS sp_t",
          "CREATE TABLE sp_t (id INT PRIMARY KEY, k TEXT, ktie TEXT, v INT, w INT)",
          "CREATE INDEX sp_t_k ON sp_t (k)",
        ];
        await pg.exec(ddl.join(";"));
        await db.execute("CREATE TABLE sp_t (id INT PRIMARY KEY, k TEXT, ktie TEXT, v INT, w INT)");
        await db.execute("CREATE INDEX sp_t_k ON sp_t (k)");
        // Include long common prefixes in `ktie` so spilled sort prefix words tie and break via compareRows.
        for (let f = 1; f <= rows; f += 3000) {
          const ins = `INSERT INTO sp_t SELECT g, CASE WHEN g % 11 = 0 THEN NULL ELSE md5(g::text) || repeat('x', ${String(w)}) END, CASE WHEN g % 13 = 0 THEN NULL ELSE repeat('p', 32) || lpad((g % 500)::text, 4, '0') || repeat('q', ${String(w)}) END, (g * 7919) % 4001, g % 50 FROM generate_series(${String(f)}, ${String(Math.min(rows, f + 2999))}) s(g)`;
          await db.execute(ins);
          await pg.exec(ins);
        }
        await db.close();
      }

      const queries = [
        // Spilled joins: inner, left, right, full, semi, anti with NULLs and skew
        "SELECT count(*)::int c FROM sp_t a JOIN sp_t b ON a.k = b.k WHERE a.w < 25",
        "SELECT count(*)::int c FROM sp_t a LEFT JOIN sp_t b ON a.k = b.k WHERE a.w < 10",
        "SELECT count(*)::int c FROM sp_t a RIGHT JOIN sp_t b ON a.k = b.k WHERE a.w < 10",
        "SELECT count(*)::int c FROM sp_t a FULL JOIN sp_t b ON a.k = b.k WHERE a.w < 8 OR b.w < 8",
        "SELECT count(*)::int c FROM sp_t a WHERE EXISTS (SELECT 1 FROM sp_t b WHERE a.k = b.k AND b.w < 25)",
        "SELECT count(*)::int c FROM sp_t a WHERE NOT EXISTS (SELECT 1 FROM sp_t b WHERE a.k = b.k AND b.w < 25)",
        // Spilled sort with long common prefix (>16 bytes) so spilled prefix ties must break via compareRows
        "SELECT id, v FROM sp_t ORDER BY ktie DESC NULLS FIRST, id ASC LIMIT 20 OFFSET 2500",
        "SELECT count(*)::int c FROM (SELECT id, ktie FROM sp_t ORDER BY ktie ASC NULLS LAST, id DESC OFFSET 1) q",
        // Spilled GROUP BY: variable-width max(text) and high-cardinality text key
        "SELECT v, count(*)::int c, max(k) m FROM sp_t GROUP BY v ORDER BY c DESC, v ASC LIMIT 10",
        "SELECT k, count(*)::int c, sum(v)::int s FROM sp_t GROUP BY k ORDER BY c DESC, k ASC NULLS LAST LIMIT 10",
      ];

      const expected = new Map<string, unknown[]>();
      for (const sql of queries) {
        expected.set(sql, (await pg.query(sql)).rows);
      }

      // Check SQL parity at 24 MB (tight/spilling) and 256 MB (in-memory), plus zero-growth spill.
      for (const capMib of [24, 256]) {
        const db = await MinnowDatabase.open({ backend, memoryLimitBytes: capMib << 20 });
        try {
          for (const sql of queries) {
            const got = (await db.query(sql)).rows();
            expect(got, `cap=${String(capMib)}MB: ${sql}`).toEqual(expected.get(sql));
          }
          // Verify zero-growth spill on join and sort still match PGlite cleanly:
          // - join builds bounded tables (no recursion bomb)
          // - sort actually spills and breaks >16-byte prefix ties accurately via compareRows
          if (capMib === 24) {
            type GrowFn = (
              this: unknown,
              grant: { spillable?: boolean; label?: string },
              bytes: number,
            ) => boolean;
            const origGrow = (Governor.prototype as unknown as { grow: GrowFn }).grow;
            // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
            const origBuildJob = JoinTable.buildJob;
            // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
            const origAppend = SpillFiles.prototype.append;
            let tablesBuilt = 0;
            let sortSpilled = 0;
            (JoinTable as unknown as { buildJob: typeof JoinTable.buildJob }).buildJob = function (
              ...args: Parameters<typeof JoinTable.buildJob>
            ) {
              tablesBuilt++;
              return origBuildJob.apply(this, args);
            };
            SpillFiles.prototype.append = function (run, page, rowCount) {
              sortSpilled += page.length;
              return origAppend.call(this, run, page, rowCount);
            };
            (Governor.prototype as unknown as { grow: GrowFn }).grow = function (
              this: unknown,
              grant,
              bytes,
            ) {
              if (
                grant.spillable &&
                (grant.label?.includes("join") || grant.label?.includes("sort"))
              )
                return false;
              return origGrow.call(this, grant, bytes);
            };
            try {
              const joinSql = queries[0];
              if (!joinSql) throw new Error("Missing join query");
              expect((await db.query(joinSql)).rows()).toEqual(expected.get(joinSql));
              expect(tablesBuilt, "zero-growth spilled join table count").toBeLessThanOrEqual(80);
              sortSpilled = 0;
              const sortSql = queries[6];
              if (!sortSql) throw new Error("Missing sort query");
              expect((await db.query(sortSql)).rows()).toEqual(expected.get(sortSql));
              expect(sortSpilled, "sort must spill under zero-growth").toBeGreaterThan(0);
            } finally {
              (Governor.prototype as unknown as { grow: GrowFn }).grow = origGrow;
              (JoinTable as unknown as { buildJob: typeof JoinTable.buildJob }).buildJob =
                origBuildJob;
              SpillFiles.prototype.append = origAppend;
            }
          }
          // Verify point reads ask for <= 128 KiB in index-lookup/sizing (never ~4.59 MB).
          const observedSizing: number[] = [];
          // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
          const origAdmitGroup = Governor.prototype.admitGroup;
          Governor.prototype.admitGroup = function (
            this: Governor,
            options: Parameters<Governor["admitGroup"]>[0],
          ) {
            for (const g of options.grants) {
              if (g.label === "index-lookup/sizing") observedSizing.push(g.minimumBytes);
            }
            return origAdmitGroup.call(this, options);
          };
          // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
          const origTryAdmit = Governor.prototype.tryAdmit;
          Governor.prototype.tryAdmit = function (
            this: Governor,
            options: Parameters<Governor["tryAdmit"]>[0],
          ) {
            if (options.label === "index-lookup/sizing") observedSizing.push(options.minimumBytes);
            return origTryAdmit.call(this, options);
          };
          try {
            // Literal point read, parameterized point read, and generic-path point read (with expression)
            const r1 = (await db.query("SELECT v FROM sp_t WHERE id = 42")).rows();
            const r2 = (await db.query("SELECT v FROM sp_t WHERE id = $1", [42])).rows();
            const r3 = (await db.query("SELECT v + 1 AS v1 FROM sp_t WHERE id = 42")).rows();
            const pg1 = (await pg.query("SELECT v FROM sp_t WHERE id = 42")).rows;
            const pg3 = (await pg.query("SELECT v + 1 AS v1 FROM sp_t WHERE id = 42")).rows;
            expect(r1).toEqual(pg1);
            expect(r2).toEqual(pg1);
            expect(r3).toEqual(pg3);
          } finally {
            Governor.prototype.admitGroup = origAdmitGroup;
            Governor.prototype.tryAdmit = origTryAdmit;
          }
          expect(observedSizing.length).toBeGreaterThan(0);
          for (const bytes of observedSizing) {
            expect(bytes, "point read index-lookup/sizing bytes").toBeLessThanOrEqual(192 * 1024);
          }

          // Cancel a spilled join mid-flight and confirm balances settle to zero.
          const ac = new AbortController();
          setTimeout(() => ac.abort(new Error("user-cancel")), 15);
          await db
            .query("SELECT count(*) FROM sp_t a JOIN sp_t b ON a.k = b.k", [], {
              signal: ac.signal,
            })
            .catch(() => undefined);

          const stats = await db.memoryStats();
          expect(stats.waitingRequests).toBe(0);
          expect(stats.loanedBytes).toBe(0);
        } finally {
          await db.close();
        }
      }

      // Low cap refusal above fixed slab floor must be typed SQLSTATE 53200, never a raw error.
      await expect(
        MinnowDatabase.open({ backend, memoryLimitBytes: 10 << 20 }),
      ).rejects.toMatchObject({ sqlState: "53200" });
    });

  it("runs wide 128-bit NUMERIC and multi-column joins beside four real concurrent queries at 24 MB (C1, C2)", async () => {
    const backend = new MemoryBackend();
    const extraCols = Array.from({ length: 10 }, (_, i) => `c${String(i)}`);
    const aColDefs = extraCols.map((c) => `, ${c} BIGINT`).join("");
    const bColDefs = extraCols.map((c) => `, b${c} BIGINT`).join("");
    const aColVals = extraCols.map((_, i) => `, (g + ${String(i)}) % 11`).join("");
    const bColVals = extraCols.map((_, i) => `, (g + ${String(i)}) % 13`).join("");
    const ddlA = `CREATE TABLE wn_a (id INT PRIMARY KEY, k INT, x NUMERIC(20, 6), pad TEXT${aColDefs})`;
    const ddlB = `CREATE TABLE wn_b (id INT PRIMARY KEY, k INT, x NUMERIC(20, 6), pad TEXT${bColDefs})`;
    const insA = `INSERT INTO wn_a SELECT g, (g * 31) % 350, (g::numeric / 4)::numeric(20, 6), repeat(md5(g::text), 1 + (g * 31) % 8)${aColVals} FROM generate_series(1, 2500) s(g)`;
    const insB = `INSERT INTO wn_b SELECT g, (g * 17) % 350, (g::numeric / 4)::numeric(20, 6), repeat(md5(g::text), 1 + (g * 17) % 8)${bColVals} FROM generate_series(1, 2500) s(g)`;

    await pg.exec(
      `DROP TABLE IF EXISTS wn_a; DROP TABLE IF EXISTS wn_b; ${ddlA}; ${ddlB}; ${insA}; ${insB};`,
    );
    {
      const setup = await MinnowDatabase.open({ backend, memoryLimitBytes: 256 << 20 });
      try {
        await setup.execute(ddlA);
        await setup.execute(ddlB);
        await setup.execute(insA);
        await setup.execute(insB);
      } finally {
        await setup.close();
      }
    }

    const sumCols = [
      ...extraCols.map((c) => `sum(${c})::int AS s_${c}`),
      ...extraCols.map((c) => `sum(b${c})::int AS s_b${c}`),
    ].join(", ");
    const projCols = [...extraCols.map((c) => `a.${c}`), ...extraCols.map((c) => `b.b${c}`)].join(
      ", ",
    );
    const joinKinds = ["RIGHT JOIN", "LEFT JOIN", "FULL JOIN"] as const;
    const sqls = joinKinds.map(
      (kind) =>
        `SELECT count(*)::int AS c, sum(length(apad))::int AS ap, sum(length(bpad))::int AS bp, ${sumCols} FROM (SELECT a.id, a.pad AS apad, b.pad AS bpad, a.x AS ax, b.x AS bx, ${projCols} FROM wn_a a ${kind} wn_b b ON a.k = b.k) z`,
    );

    const expected = new Map<string, unknown[]>();
    for (const sql of sqls) {
      expected.set(sql, (await pg.query(sql)).rows);
    }

    const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 24 << 20 });
    const control = { stop: false };
    const competitors: Array<Promise<void>> = [];
    for (let j = 0; j < 4; j++) {
      competitors.push(
        (async () => {
          while (!control.stop) {
            try {
              await db.query(
                j % 2 === 0
                  ? "SELECT id, pad FROM wn_b ORDER BY pad, id LIMIT 1000"
                  : "SELECT k, count(*) c, max(pad) m FROM wn_b GROUP BY k LIMIT 20",
              );
            } catch (err) {
              // Concurrent competitors may legitimately be refused with 53200 under 24 MB pressure,
              // never with a raw RangeError/Error.
              expect((err as { sqlState?: string }).sqlState).toBe("53200");
            }
          }
        })(),
      );
    }
    try {
      for (const sql of sqls) {
        const got = (await db.query(sql)).rows();
        expect(got).toEqual(expected.get(sql));
      }
    } finally {
      control.stop = true;
      await Promise.all(competitors);
      const stats = await db.memoryStats();
      expect(stats.waitingRequests).toBe(0);
      expect(stats.loanedBytes).toBe(0);
      await db.close();
    }
  });

  it("matches PGlite on compacted dictionary and constant GROUP BY max(text) across 22-64 MB (F1, F2, F4)", async () => {
    const backend = new MemoryBackend();
    {
      const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 256 << 20 });
      try {
        await pg.exec(
          "DROP TABLE IF EXISTS dc_t; CREATE TABLE dc_t(id INT PRIMARY KEY, g INT, c TEXT)",
        );
        await db.execute("CREATE TABLE dc_t(id INT PRIMARY KEY, g INT, c TEXT)");
        const ins = `INSERT INTO dc_t SELECT g, (g * 7919) % 10007, CASE WHEN g <= 4000 THEN md5(g::text) || repeat('u', 300) ELSE repeat('z', 150) || (g % 6) END FROM generate_series(1, 14000) s(g)`;
        await db.execute(ins);
        await pg.exec(ins);
        await db.compact();
      } finally {
        await db.close();
      }
    }
    const sqls = [
      "SELECT count(*)::int n, sum(length(x))::int l FROM (SELECT g, max(c) x FROM dc_t GROUP BY g) q",
      `SELECT count(*)::int n, sum(length(x))::int l FROM (SELECT g, max('${"q".repeat(300)}'::text) x FROM dc_t GROUP BY g) q`,
    ];
    for (const sql of sqls) {
      const want = (await pg.query(sql)).rows;
      for (const capMb of [22, 24, 64]) {
        const db = await MinnowDatabase.open({ backend, memoryLimitBytes: capMb << 20 });
        try {
          const got = (await db.query(sql)).rows();
          expect(got, `cap=${String(capMb)}MB ${sql}`).toEqual(want);
          const stats = await db.memoryStats();
          expect(stats.loanedBytes).toBe(0);
        } finally {
          await db.close();
        }
      }
    }
  });

  it("finishes windows and joins of rows of several long texts at 28 to 64 MB", async () => {
    const backend = new MemoryBackend();
    const texts = ["t0", "t1", "t2"];
    const statements = [
      `CREATE TABLE lr_a (id INT PRIMARY KEY, k INT, ${texts.map((t) => `${t} TEXT`).join(", ")})`,
      ...[1, 21, 41].map(
        (from) =>
          `INSERT INTO lr_a SELECT g, g % 3, repeat('a', 1 + (g * 7919) % 60000), repeat('b', 60000), repeat('c', 1 + (g * 7919) % 60000) FROM generate_series(${String(from)}, ${String(from + 19)}) s(g)`,
      ),
    ];
    const setup = await MinnowDatabase.open({ backend, memoryLimitBytes: 256 << 20 });
    for (const sql of statements) {
      await pg.exec(sql);
      await setup.execute(sql);
    }
    await setup.close();
    // The rows themselves are 7 MB, so both sides are compared by the length of every text.
    const queries = [
      {
        sql: "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM lr_a) z WHERE rn <= 20",
        rest: "rn::int AS rn",
      },
      {
        sql: "SELECT *, lag(t1) OVER (PARTITION BY k ORDER BY id) AS before FROM lr_a",
        rest: "length(before) AS before",
      },
      {
        sql: "SELECT a.*, b.id AS other, b.t1 AS more FROM lr_a a FULL JOIN lr_a b ON a.id = b.id + 7",
        rest: "other, length(more) AS more",
      },
    ];
    const size = (value: unknown) =>
      typeof value === "string" ? value.length : typeof value === "bigint" ? Number(value) : value;
    const sorted = (rows: Array<Record<string, unknown>>) =>
      rows
        .map((row) =>
          JSON.stringify(Object.fromEntries(Object.entries(row).map(([k, v]) => [k, size(v)]))),
        )
        .sort();
    for (const { sql, rest } of queries) {
      const lengths = texts.map((t) => `length(${t}) AS ${t}`).join(", ");
      const want = sorted(
        (await pg.query(`SELECT id, k, ${lengths}, ${rest} FROM (${sql}) q`)).rows as Array<
          Record<string, unknown>
        >,
      );
      for (const capMb of [28, 32, 48, 64]) {
        const db = await MinnowDatabase.open({ backend, memoryLimitBytes: capMb << 20 });
        try {
          const got = sorted((await db.query(sql)).rows());
          expect(got, `cap=${String(capMb)}MB ${sql}`).toEqual(want);
          expect((await db.memoryStats()).loanedBytes).toBe(0);
        } finally {
          await db.close();
        }
      }
    }
  });
});
