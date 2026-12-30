/** Ordinary SQL over real writes. PostgreSQL owns equality, NULLs and lexical ordering. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterEach, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, STAR_JOIN_COUNT_REACH, STAR_SQL_REACH } from "../../testing/reach.js";
import { StarDictionaryBooks } from "../exec/star-dictionary.js";
import { createExecutor } from "../exec/create.js";
import { QueryCancelledError } from "../exec/errors.js";
import { Governor } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

afterEach(() => vi.restoreAllMocks());
const literal = (v: string | number | boolean | null): string =>
  v === null ? "NULL" : typeof v === "string" ? `'${v.replaceAll("'", "''")}'` : String(v);
const modes = [
  "like",
  "ilike",
  "not-like",
  "escaped-like",
  "one-dimension",
  "two-dimensions",
  "attribute-boolean",
  "left-fallback",
  "stored",
  "single-key",
  "memory",
  "mixed",
  "non-PK",
  "composite",
  "parameter",
  "wide",
  "computed",
  "zero",
] as const;
const joinCountModes = [
  "ordered",
  "ties",
  "row order",
  "filtered",
  "parameter",
  "overflow",
  "division by zero",
  "cast error",
  "small cap",
  "cancel",
] as const;
const canonical = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((r) => ({
    x: r.x,
    y: r.y,
    z: r.z,
    n: Number(r.n),
    s: r.s === null ? null : Number(r.s),
  }));

it.each(seedsFor("next-executor-star-dictionary", [0xb76b, 0xb76c]))(
  "uses certified SQL producers and exact generic fallbacks (seed %i)",
  async (seed) => {
    const core = await new StorageCore(8192).open(),
      pg = new PGlite();
    const encode = vi.spyOn(StarDictionaryBooks.prototype, "encode");
    const reach = createReach("SQL star dictionary", STAR_SQL_REACH);
    const candidate = createExecutor(),
      control = createExecutor({ starDictionary: false });
    try {
      await pg.waitReady;
      for (const name of ["f_stored", "f_memory", "f_mixed"]) {
        const ddl = `CREATE TABLE ${name}(ka TEXT,kb TEXT,kc TEXT,v DOUBLE PRECISION)`;
        await core.execute(ddl);
        await pg.exec(ddl);
      }
      const keys = Array.from({ length: 12 }, (_, i) => `k${String(i)}`);
      const texts = ["z", "a", "汉", "", null, "a_", "Z%", "Ä", "ä"];
      for (const name of ["a", "b", "c", "a_plain", "a_composite", "c_wide"]) {
        const composite = name === "a_composite";
        const ddl = `CREATE TABLE ${name}(k TEXT${name === "a_plain" || composite ? "" : " PRIMARY KEY"},t TEXT,label TEXT,active BOOLEAN,weight DOUBLE PRECISION${composite ? ", extra INTEGER, PRIMARY KEY(k,extra)" : ""})`;
        await core.execute(ddl);
        await pg.exec(ddl);
        const rows = keys.map((k, i) => ({
          k,
          t: texts[(i + (name === "b" ? 2 : 0)) % texts.length] ?? null,
          label: name === "c_wide" ? "w".repeat(140000) : `${String(11 - i)}汉`,
          active: i % 4 !== 1,
          weight: (i % 4) + 1,
        }));
        if (name === "a_plain") {
          const first = rows[0];
          if (!first) throw new Error("Missing dimension fixture");
          rows.push({ ...first, t: "duplicate" });
        }
        const values = composite ? rows.map((r) => ({ ...r, extra: 0 })) : rows;
        await core.writeBatch("insertBatch", name, values);
        await pg.exec(
          `INSERT INTO ${name} VALUES ${values.map((r) => `(${Object.values(r).map(literal).join(",")})`).join(",")}`,
        );
      }
      const key = (i: number): string => {
        const value = keys[i];
        if (value === undefined) throw new Error("Missing fact key");
        return value;
      };
      const fact = Array.from({ length: 4097 }, (_, i) => ({
        ka: i % 17 === 0 ? null : key(i % 12),
        kb: key(Math.floor(i / 3) % 12),
        kc: i % 19 === 0 ? "missing" : key(Math.floor(i / 7) % 12),
        v: i / 4,
      }));
      await core.writeBatch("insertBatch", "f_stored", fact);
      await core.writeBatch("insertBatch", "f_mixed", fact.slice(0, 2049));
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      await core.writeBatch("insertBatch", "f_memory", fact);
      await core.writeBatch("insertBatch", "f_mixed", fact.slice(2049));
      for (const name of ["f_stored", "f_memory", "f_mixed"])
        await pg.exec(
          `INSERT INTO ${name} VALUES ${fact.map((r) => `(${Object.values(r).map(literal).join(",")})`).join(",")}`,
        );
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(...modes),
          fc.boolean(),
          fc.boolean(),
          async (mode, descending, sumOrder) => {
            reach.beginHistory();
            const table =
              mode === "memory" ? "f_memory" : mode === "mixed" ? "f_mixed" : "f_stored";
            const a = mode === "non-PK" ? "a_plain" : mode === "composite" ? "a_composite" : "a",
              c = mode === "wide" ? "c_wide" : "c";
            const one = mode === "one-dimension",
              two = mode === "two-dimensions",
              left = mode === "left-fallback";
            const single = mode === "single-key" || one;
            const extra = single ? "" : two ? ",b.t AS y" : ",b.t AS y,c.label AS z";
            const grouping = single ? "" : two ? ",b.t" : ",b.t,c.label";
            const ordering = single ? "" : two ? ",y" : ",y,z";
            const join = left ? "LEFT JOIN" : "JOIN";
            const filter = ["like", "ilike", "not-like", "escaped-like"].includes(mode)
              ? mode === "ilike"
                ? "a.t ILIKE 'Ä%'"
                : mode === "not-like"
                  ? "a.t NOT LIKE '%a%'"
                  : mode === "escaped-like"
                    ? "a.t LIKE '%!_%' ESCAPE '!'"
                    : "a.t LIKE '%a%'"
              : left
                ? "TRUE"
                : mode === "attribute-boolean"
                  ? "(a.active OR a.t IS NULL) AND NOT (a.weight<2) AND (a.t IS NOT NULL OR a.weight>2) AND b.weight>1"
                  : one
                    ? "a.active"
                    : "a.active AND b.weight>1";
            const group = "a.t",
              value = mode === "computed" ? "f.v+0.25" : "f.v";
            const sql = `SELECT ${group} AS x${extra},COUNT(*) AS n,SUM(${value}) AS s FROM ${table} f
            ${join} ${a} a ON a.k=f.ka${one ? "" : ` ${join} b ON b.k=f.kb`}${one || two ? "" : ` ${join} ${c} c ON c.k=f.kc`}
            WHERE ${filter}${mode === "wide" ? " AND f.v<1" : mode === "parameter" ? " AND f.v>$1" : ""}
            GROUP BY ${group}${grouping} ORDER BY ${sumOrder ? "s DESC," : ""}x ${descending ? "DESC" : "ASC"} NULLS FIRST${ordering}
            LIMIT ${String(mode === "zero" ? 0 : single ? 2 : 7)} OFFSET 1`;
            const args = mode === "parameter" ? [0.5] : [];
            encode.mockClear();
            core.executor.prepare = candidate.prepare.bind(candidate);
            const result = await core.execute(sql, args);
            if (result.kind !== "rows" || !("batches" in result))
              throw new Error("Missing star rows");
            const rows = canonical(oracleRows(result));
            const selected =
              mode === "stored" ||
              mode === "single-key" ||
              mode === "memory" ||
              mode === "mixed" ||
              one ||
              two ||
              mode === "attribute-boolean" ||
              ["like", "ilike", "not-like", "escaped-like"].includes(mode);
            expect(encode.mock.calls.length > 0).toBe(selected);
            if (selected) {
              expect(
                core.lastProfile?.operators
                  .filter((op) => op.op === "join")
                  .every((op) => op.spilledBytes === 0),
              ).toBe(true);
              reach.reach("resident joins");
            }
            const expected = canonical(
              (await pg.query(sql, args)).rows as Array<Record<string, unknown>>,
            );
            expect(rows).toEqual(expected);
            core.executor.prepare = control.prepare.bind(control);
            const original = await core.execute(sql, args);
            if (original.kind !== "rows" || !("batches" in original))
              throw new Error("Missing control rows");
            expect(rows).toEqual(canonical(oracleRows(original)));
            expect(core.spill.bytesInUse).toBe(0);
            reach.reach(mode);
            reach.reach("PG exact");
            reach.reach("generic exact");
            reach.reach(descending ? "descending" : "ascending");
            reach.reach(sumOrder ? "aggregate order" : "lexical top-N");
          },
        ),
        {
          seed,
          numRuns: 28,
          examples: [
            ["stored", false, false],
            ["like", false, false],
            ["ilike", true, true],
            ["not-like", false, true],
            ["escaped-like", true, false],
            ["one-dimension", false, false],
            ["two-dimensions", true, true],
            ["attribute-boolean", false, false],
            ["left-fallback", true, false],
            ["single-key", false, false],
            ["memory", true, false],
            ["mixed", false, true],
            ["non-PK", true, false],
            ["composite", false, true],
            ["parameter", false, true],
            ["wide", false, false],
            ["computed", true, true],
            ["zero", false, false],
          ],
        },
      );
      reach.assertReached();
    } finally {
      encode.mockRestore();
      await core.close();
      await pg.close();
    }
  },
  180000,
);

it("preserves exact float bits, BOM UTF-8 bytes, LIMIT ties, and unordered order on 3-dim star shape", async () => {
  const pg = new PGlite();
  await pg.waitReady;
  const starSql =
    "SELECT a.tier AS tier_a,b.tier AS tier_b,c.label AS label_c,COUNT(*) AS n,SUM(f.v) AS s FROM sf f JOIN sa a ON a.k=f.a JOIN sb b ON b.k=f.b JOIN sc c ON c.k=f.c WHERE a.active AND b.weight>1 AND c.tier='t1' GROUP BY a.tier,b.tier,c.label ORDER BY s DESC,tier_a,tier_b,label_c LIMIT 50";
  const unorderedSql = starSql.slice(0, starSql.indexOf(" ORDER BY"));
  const bits = (rows: ReturnType<typeof oracleRows>) =>
    rows.map((row) =>
      Object.entries(row).map(([name, v]) => [
        name,
        typeof v === "number" ? Buffer.from(new Float64Array([v]).buffer).toString("hex") : v,
      ]),
    );
  const read = async (core: StorageCore, statement: string) => {
    const result = await core.execute(statement);
    if (!("batches" in result)) throw new Error("No star result");
    return oracleRows(result);
  };
  try {
    for (const reversed of [false, true]) {
      const core = await new StorageCore(32).open();
      try {
        const cardinality = 7;
        const dimensions = ["sa", "sb", "sc"].map((name, d) => ({
          name,
          rows: Array.from({ length: cardinality }, (_, i) => {
            const id = reversed ? cardinality - 1 - i : i;
            return {
              k: `key-${String(id)}`,
              tier: id % 3 === 0 ? null : id % 2 === 0 ? "t1" : "t0",
              label: id % 3 === 0 ? null : (["", "λ", "\ufeffx"][id % 3] ?? ""),
              weight: id % 4,
              active: d !== 0 || id % 4 !== 0,
            };
          }),
        }));
        const facts = Array.from({ length: 128 }, (_, id) => ({
          id,
          a: id % 17 === 0 ? null : `key-${String(id % (cardinality + 1))}`,
          b: `key-${String(Math.floor(id / 3) % (cardinality + 1))}`,
          c: `key-${String(Math.floor(id / 5) % (cardinality + 1))}`,
          v: id % 11 === 0 ? null : ((id % 31) - 15) / 4,
        }));
        await pg.exec("DROP TABLE IF EXISTS sf,sa,sb,sc");
        const ddl =
          "CREATE TABLE sf(id INTEGER PRIMARY KEY,a TEXT,b TEXT,c TEXT,v DOUBLE PRECISION)";
        await core.execute(ddl);
        await pg.exec(ddl);
        for (const d of dimensions) {
          const stmt = `CREATE TABLE ${d.name}(k TEXT PRIMARY KEY,tier TEXT,label TEXT,weight DOUBLE PRECISION,active BOOLEAN)`;
          await core.execute(stmt);
          await pg.exec(stmt);
          await core.writeBatch("insertBatch", d.name, d.rows);
          await pg.query(
            `INSERT INTO ${d.name} SELECT * FROM json_to_recordset($1::json) x(k text,tier text,label text,weight double precision,active boolean)`,
            [JSON.stringify(d.rows)],
          );
        }
        await core.writeBatch("insertBatch", "sf", facts);
        await pg.query(
          "INSERT INTO sf SELECT * FROM json_to_recordset($1::json) x(id int,a text,b text,c text,v double precision)",
          [JSON.stringify(facts)],
        );
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();
        const control = createExecutor({ starDictionary: false });
        const prepare = vi
          .spyOn(core.executor, "prepare")
          .mockImplementation((plan) => control.prepare(plan));
        let before: Awaited<ReturnType<typeof read>>;
        let unsortedBefore: Awaited<ReturnType<typeof read>>;
        try {
          before = await read(core, starSql);
          unsortedBefore = await read(core, unorderedSql);
        } finally {
          prepare.mockRestore();
        }
        const encode = vi.spyOn(StarDictionaryBooks.prototype, "encode");
        let after: Awaited<ReturnType<typeof read>>;
        try {
          after = await read(core, starSql);
          expect(encode.mock.calls.length).toBeGreaterThan(0);
        } finally {
          encode.mockRestore();
        }
        expect(bits(after)).toEqual(bits(before));
        expect(bits(await read(core, starSql))).toEqual(bits(after));
        expect(bits(await read(core, unorderedSql))).toEqual(bits(unsortedBefore));
        const reference = await pg.query<{
          tier_a: string | null;
          tier_b: string | null;
          label_c: string | null;
          n: number | string | bigint;
          s: number | null;
        }>(`SELECT
          encode(convert_to(q.tier_a,'UTF8'),'hex') AS tier_a,
          encode(convert_to(q.tier_b,'UTF8'),'hex') AS tier_b,
          encode(convert_to(q.label_c,'UTF8'),'hex') AS label_c,q.n,q.s
          FROM (${starSql}) q ORDER BY q.s DESC,q.tier_a COLLATE "C",
          q.tier_b COLLATE "C",q.label_c COLLATE "C"`);
        const decodeHex = (value: unknown) => {
          if (value === null) return null;
          if (typeof value !== "string") throw new Error("Missing PostgreSQL byte result");
          return Buffer.from(value, "hex").toString("utf8");
        };
        expect(after).toEqual(
          reference.rows.map((row) => ({
            tier_a: decodeHex(row.tier_a),
            tier_b: decodeHex(row.tier_b),
            label_c: decodeHex(row.label_c),
            n: Number(row.n),
            s: row.s,
          })),
        );
      } finally {
        await core.close();
        expect(core.harness.governor.usedBytes).toBe(0);
      }
    }
  } finally {
    await pg.close();
  }
}, 60000);

/** PostgreSQL owns the groups and errors; the ordinary recipe owns row order and float bits. */
it.each(seedsFor("next-executor-star-join-count", [0xb76d, 0xb76e]))(
  "joins one to eight dimensions exactly as PGlite and the ordinary recipe (seed %i)",
  async (seed) => {
    const core = await new StorageCore(8192).open(),
      pg = new PGlite();
    const reach = createReach("star join count", STAR_JOIN_COUNT_REACH);
    const candidate = createExecutor(),
      control = createExecutor({ starDictionary: false });
    const dimensions = Array.from({ length: 8 }, (_, d) => d);
    const bits = (rows: ReturnType<typeof oracleRows>) =>
      rows.map((row) =>
        Object.values(row).map((v) =>
          typeof v === "number" ? Buffer.from(new Float64Array([v]).buffer).toString("hex") : v,
        ),
      );
    const run = async (
      star: boolean,
      sql: string,
      params: string[],
      signal?: AbortSignal,
      capMiB = 256,
    ) => {
      core.executor.prepare = (star ? candidate : control).prepare.bind(star ? candidate : control);
      const governor = new Governor(capMiB << 20);
      try {
        const result = await core.execute(sql, params, signal, governor);
        if (!("batches" in result)) throw new Error("Missing star rows");
        return { rows: oracleRows(result), code: null };
      } catch (error) {
        return { rows: [], code: String((error as { sqlState?: string }).sqlState), error };
      } finally {
        expect(governor.usedBytes).toBe(0);
      }
    };
    try {
      await pg.waitReady;
      const both = async (sql: string) => {
        await core.execute(sql);
        await pg.exec(sql);
      };
      await both(
        `CREATE TABLE f(${dimensions.map((d) => `k${String(d)} TEXT`).join(",")},v DOUBLE PRECISION,w DOUBLE PRECISION,big DOUBLE PRECISION,z INTEGER)`,
      );
      for (const d of dimensions) {
        await both(
          `CREATE TABLE d${String(d)}(k TEXT PRIMARY KEY,t TEXT,active BOOLEAN,z INTEGER)`,
        );
        await both(
          `INSERT INTO d${String(d)} VALUES ${Array.from({ length: 6 }, (_, i) => `('k${String(i)}',${literal([null, "", "t1"][(i + d) % 3] ?? null)},${String((i + d) % 5 !== 0)},${String(i)})`).join(",")}`,
        );
      }
      // Key k6 has no dimension row; the last batch is short.
      const facts = Array.from({ length: 2300 }, (_, i) => [
        ...dimensions.map((d) =>
          (i + d) % 23 === 0 ? null : `k${String(Math.floor(i / (d + 1)) % (d % 2 === 0 ? 7 : 6))}`,
        ),
        i % 29 === 0 ? null : ((i % 64) - 31) / 4,
        ((i * 7919) % 1000) / 7 - 60,
        1e308,
        i % 3,
      ]);
      await both(
        `INSERT INTO f VALUES ${facts.map((r) => `(${r.map(literal).join(",")})`).join(",")}`,
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 1, max: 8 }),
          fc.constantFrom(...joinCountModes),
          fc.integer({ min: 1, max: 40 }),
          fc.integer({ min: 0, max: 5 }),
          async (joins, mode, limit, at) => {
            reach.beginHistory();
            const used = dimensions.slice(0, joins).map(String);
            const keys = used.map((d) => `d${d}.t`).join(",");
            const order = used.map((_, i) => String(i + 1)).join(",");
            const filter = {
              filtered: `d${String(at % joins)}.active`,
              parameter: `d${String(at % joins)}.t=$1`,
              "division by zero": `1/d${String(at % joins)}.z>=0`,
              "cast error": `CAST(d${String(at % joins)}.k AS INTEGER)>0`,
            }[mode as string];
            const sql = `SELECT ${used.map((d) => `d${d}.t AS t${d}`).join(",")},COUNT(*) AS n,SUM(f.v) AS s${mode === "row order" || mode === "small cap" ? ",SUM(f.w) AS w,AVG(f.w) AS a" : ""}${mode === "overflow" ? ",SUM(f.big) AS b" : ""} FROM f ${used
              .map((d) => `JOIN d${d} ON d${d}.k=f.k${d}`)
              .join(
                " ",
              )} ${filter === undefined ? "" : `WHERE ${filter} `}GROUP BY ${keys}${mode === "row order" || mode === "small cap" ? "" : ` ORDER BY n DESC${mode === "ties" ? "" : `,${order}`} LIMIT ${String(limit)}`}`;
            const params = mode === "parameter" ? [["", "t1", "none"][at % 3] ?? ""] : [];
            const spy = vi.spyOn(StarDictionaryBooks.prototype, "encode");
            try {
              const native = await run(false, sql, params);
              expect(spy).not.toHaveBeenCalled();
              if (mode === "cancel") {
                const stop = new AbortController();
                let calls = 0;
                spy.mockRestore();
                // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked with .call(this).
                const encode = StarDictionaryBooks.prototype.encode;
                const stopping = vi
                  .spyOn(StarDictionaryBooks.prototype, "encode")
                  .mockImplementation(function (this: StarDictionaryBooks, scan, batch) {
                    if (calls++ === at % (joins + 1)) stop.abort();
                    return encode.call(this, scan, batch);
                  });
                try {
                  const { error } = await run(true, sql, params, stop.signal);
                  expect(error).toBeInstanceOf(QueryCancelledError);
                } finally {
                  stopping.mockRestore();
                }
              } else if (mode === "small cap") {
                const small = await run(true, sql, params, undefined, limit);
                if (small.code === null) expect(bits(small.rows)).toEqual(bits(native.rows));
                else expect(small.error).toBeInstanceOf(MemoryAdmissionError);
                reach.reach(small.code === null ? "answered under a cap" : "refused under a cap");
              } else {
                const star = await run(true, sql, params);
                const encoded = spy.mock.calls.length > 0;
                // A dimension without a matching row ends the statement before any encoding.
                if (params[0] !== "none")
                  expect(encoded).toBe(!["division by zero", "cast error"].includes(mode));
                expect(star.code).toBe(native.code);
                expect(bits(star.rows)).toEqual(bits(native.rows));
                if (mode !== "row order") {
                  const reference = await pg.query<Record<string, unknown>>(sql, params).then(
                    ({ rows }) => ({ rows, code: null }),
                    (error: unknown) => ({ rows: [], code: (error as { code: string }).code }),
                  );
                  expect(star.code).toBe(reference.code);
                  const plain = (rows: ReadonlyArray<Record<string, unknown>>) =>
                    rows.map((r) =>
                      mode === "ties"
                        ? Number(r.n)
                        : { ...r, n: Number(r.n), s: r.s === null ? null : Number(r.s) },
                    );
                  expect(plain(star.rows)).toEqual(plain(reference.rows));
                }
                if (star.code !== null)
                  reach.reach(`error ${star.code}` as (typeof STAR_JOIN_COUNT_REACH)[number]);
              }
              reach.reach(mode);
              reach.reach(`${joins < 4 ? "one to three" : "four to eight"} joins`);
            } finally {
              spy.mockRestore();
            }
          },
        ),
        {
          seed,
          numRuns: 40,
          examples: joinCountModes.flatMap(
            (mode, i): Array<[number, typeof mode, number, number]> => [
              [1 + (i % 5), mode, 25, i % 6],
              [8 - (i % 5), mode, 2, 1],
            ],
          ),
        },
      );
      reach.assertReached();
    } finally {
      await core.close();
      await pg.close();
      expect(core.harness.governor.usedBytes).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);
    }
  },
  180000,
);
