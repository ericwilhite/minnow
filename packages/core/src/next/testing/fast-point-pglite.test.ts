/**
 * Generated differential suite for fast-point lookups, scalar subqueries, and resident sizing
 * caches. Compares fast-path execution against both PostgreSQL (PGlite) and the same engine with
 * `fastPoint: false` across memory/stored rows, cold/warm indexes, rolled-back DDL, explicit
 * transactions, and multi-operator SQL shapes.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach, FAST_POINT_SUBQUERY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { ParameterValue } from "../exec/executor.js";
import { compileFastPoint } from "../exec/fast-point.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { PostgresPair } from "./postgres-pair.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const SEEDS = seedsFor("next-fast-point-pglite", [7001, 7002]);
const reach = createReach("next-fast-point-pglite", FAST_POINT_SUBQUERY_REACH);

afterAll(() => {
  reach.assertReached();
});

interface Outcome {
  readonly rows?: ReadonlyArray<readonly unknown[]>;
  readonly types?: readonly number[];
  readonly names?: readonly string[];
  readonly error?: string;
  readonly message?: string;
}

const sortedRows = (o: Outcome): string =>
  JSON.stringify([...(o.rows ?? [])].map((r) => JSON.stringify(r)).sort());

function outcomesMatch(left: Outcome, right: Outcome, ordered: boolean): boolean {
  if (left.error !== undefined || right.error !== undefined) return left.error === right.error;
  if (JSON.stringify(left.types) !== JSON.stringify(right.types)) return false;
  return ordered
    ? JSON.stringify(left.rows) === JSON.stringify(right.rows)
    : sortedRows(left) === sortedRows(right);
}

async function runOnOffCore(
  pair: PostgresPair,
  off: StorageCore,
  sql: string,
  params: readonly ParameterValue[],
): Promise<Outcome> {
  const swap = pair as unknown as { core: StorageCore };
  const keep = swap.core;
  swap.core = off;
  try {
    return (await pair.engine(sql, params)) as Outcome;
  } finally {
    swap.core = keep;
  }
}

describe("fast-point and scalar subquery generated differential suite", () => {
  it.each(SEEDS)(
    "matches PGlite and fastPoint=false across relational shapes, writes, transactions, and rolled-back DDL (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rnd = mulberry32(seed);
      const int = (n: number) => Math.floor(rnd() * n);
      const pick = <X>(items: readonly X[]): X => {
        const value = items[int(items.length)];
        if (value === undefined) throw new RangeError("Empty choice list");
        return value;
      };
      const mem = pick([16, 64, 4096]);
      const pair = await PostgresPair.open(mem);
      const off = await new StorageCore(mem, undefined, undefined, { fastPoint: false }).open();

      const runBoth = async (sql: string): Promise<void> => {
        await pair.run(sql);
        await off.execute(sql);
      };

      try {
        for (const t of ["t", "p"]) {
          await runBoth(`CREATE TABLE ${t} (id int primary key, k int, b bigint, s text)`);
          for (const c of ["k", "b", "s"]) {
            if (int(4) > 0) await runBoth(`CREATE INDEX ${t}_${c} ON ${t} (${c})`);
          }
          if (int(2) === 0) await runBoth(`CREATE INDEX ${t}_kid ON ${t} (k, id)`);
          await runBoth(
            `INSERT INTO ${t} SELECT g, NULLIF(g % ${String(5 + int(20))}, 3), g * 2, 's' || (g % 17) FROM generate_series(0, ${String(25 + int(120))}) x(g)`,
          );
        }

        let params: ParameterValue[] = [];
        let nextId = 1000;
        const num = (): string => {
          const r = int(6);
          if (r === 0) {
            params.push(pick([0, 1, 2, 5, 9, null, 40]));
            return `$${String(params.length)}::int`;
          }
          return String(r === 1 ? 5000 : int(30));
        };

        const sub = (d = 0, forceTable?: "t" | "p"): string => {
          const tab = forceTable ?? pick(["t", "p"] as const);
          if (tab === "t") reach.reach("same-table subquery");
          else reach.reach("other-table subquery");
          const nested = d < 2 && int(4) === 0;
          if (nested) reach.reach("nested subquery");
          const key = nested ? `(${sub(d + 1)})` : num();
          return pick([
            `SELECT k FROM ${tab} WHERE id = ${key}`,
            `SELECT id FROM ${tab} WHERE b = ${key}`,
            `SELECT id FROM ${tab} WHERE k = ${key} ORDER BY id LIMIT 1`,
            `SELECT id FROM ${tab} WHERE k > ${key} ORDER BY k, id LIMIT 1 OFFSET ${String(int(4))}`,
            `SELECT count(*) FROM ${tab} WHERE k = ${key}`,
            `SELECT max(id) FROM ${tab} WHERE k = ${key}`,
            `SELECT id % 9 FROM ${tab} WHERE id = ${key}`,
          ]);
        };

        const S = (forceTable?: "t" | "p") => `(${sub(0, forceTable)})`;
        const V = () => (int(2) === 0 ? S() : num());

        const shapes: Record<string, () => string> = {
          eqSame: () => `SELECT id, s FROM t WHERE k = ${S("t")} ORDER BY id`,
          eqOther: () => `SELECT id, s FROM t WHERE k = ${S("p")} ORDER BY id`,
          range: () => `SELECT id, b FROM t WHERE id >= ${S()} AND id < ${V()} ORDER BY id`,
          between: () => `SELECT id FROM t WHERE k BETWEEN ${S()} AND ${V()} ORDER BY id LIMIT 7`,
          inlist: () => {
            reach.reach("IN");
            return `SELECT id, s FROM t WHERE k IN (${S()}, ${V()}, ${num()}) ORDER BY id`;
          },
          any: () => {
            reach.reach("ANY");
            return `SELECT id, s FROM t WHERE k = ANY(ARRAY[${S()}, ${V()}]) ORDER BY id`;
          },
          or: () => `SELECT id, s FROM t WHERE id = ${S()} OR k = ${V()} ORDER BY id`,
          parambeside: () => {
            params.push(int(12));
            const p = params.length;
            return `SELECT id, $${String(p)}::int q, ${S()} z FROM t WHERE k = $${String(p)}::int AND id > ${V()} ORDER BY id LIMIT 5`;
          },
          join: () => {
            reach.reach("join");
            return `SELECT a.id, c.id x, c.s FROM t a JOIN p c ON c.id = a.k WHERE a.k = ${S()} ORDER BY a.id, c.id`;
          },
          left: () => {
            reach.reach("join");
            return `SELECT a.id, c.id x, c.s FROM t a LEFT JOIN p c ON c.k = a.k AND c.id > ${S()} WHERE a.id <= ${V()} ORDER BY a.id, c.id LIMIT 20`;
          },
          lateral: () => {
            reach.reach("LATERAL");
            return `SELECT a.id, l.id x, l.s FROM t a, LATERAL (SELECT id, s FROM p WHERE p.k = a.k AND p.id > ${S()} ORDER BY id LIMIT 2) l WHERE a.id < ${V()} ORDER BY a.id, l.id`;
          },
          correlated: () =>
            `SELECT id, (SELECT max(p.id) FROM p WHERE p.k = t.k AND p.id < ${S()}) m FROM t WHERE id < ${V()} ORDER BY id`,
          union: () => {
            reach.reach("UNION");
            return `SELECT id FROM t WHERE k = ${S()} UNION ALL SELECT id FROM p WHERE k = ${S()} ORDER BY id`;
          },
          cte: () => {
            reach.reach("CTE");
            return `WITH q AS MATERIALIZED (SELECT id, k FROM t WHERE k = ${S()}) SELECT q.id, p.id x FROM q JOIN p ON p.id = q.k WHERE p.id <= ${V()} ORDER BY q.id, p.id`;
          },
          having: () =>
            `SELECT k, count(*) c FROM t WHERE id > ${S()} GROUP BY k HAVING count(*) > ${S()} ORDER BY k`,
          items: () => `SELECT ${S()} a, ${S()} b, ${num()} c, count(*) d FROM t WHERE k = ${V()}`,
          update: () => {
            reach.reach("write");
            return `UPDATE t SET b = ${S()} WHERE k = ${S()}`;
          },
          del: () => {
            reach.reach("write");
            return `DELETE FROM t WHERE id IN (${S()}, ${num()})`;
          },
          insert: () => {
            reach.reach("write");
            return `INSERT INTO t SELECT id + ${String((nextId += 1000))}, k, b, s FROM t WHERE k = ${S()} AND id > ${V()}`;
          },
        };
        const shapeNames = Object.keys(shapes);
        const allSql = "SELECT id, k, b, s FROM t ORDER BY id";
        let stored = false;
        let cold = false;

        // First cycle through every shape deterministically, then draw random shapes.
        const totalSteps = shapeNames.length + 55;
        for (let i = 0; i < totalSteps; i++) {
          if (i === 12) {
            await pair.store();
            await off.harness.path.recycleLog();
            await off.harness.path.quiesce();
            stored = true;
          } else if (i === 24) {
            await pair.core.reopen();
            await off.reopen();
            cold = true;
          } else {
            const action = int(16);
            if (action === 0) {
              await pair.store();
              await off.harness.path.recycleLog();
              await off.harness.path.quiesce();
              stored = true;
            } else if (action === 1 && int(2) === 0) {
              await pair.core.reopen();
              await off.reopen();
              cold = true;
            } else if (action === 2) {
              const updSql = `UPDATE t SET k = ${String(int(9))} WHERE id % 13 = ${String(int(13))}`;
              await runBoth(updSql);
              stored = false;
            }
          }
          if (stored) reach.reach("stored rows");
          else reach.reach("memory rows");
          if (cold) reach.reach("cold index");
          else reach.reach("warm index");

          params = [];
          const name = i < shapeNames.length ? (shapeNames[i] ?? "eqSame") : pick(shapeNames);
          const sql = shapes[name]?.() ?? "SELECT 1";
          const bound = [...params];
          const isWrite = /^(UPDATE|DELETE|INSERT)/u.test(sql);
          const pgOut = (await pair.postgres(sql, bound)) as Outcome;
          if (pgOut.error === "21000") reach.reach("cardinality 21000");

          if (isWrite) {
            let onErr: string | undefined;
            let offErr: string | undefined;
            try {
              await pair.core.execute(sql, bound);
            } catch (error) {
              onErr = (error as { sqlState?: string; code?: string }).sqlState ?? String(error);
            }
            try {
              await off.execute(sql, bound);
            } catch (error) {
              offErr = (error as { sqlState?: string; code?: string }).sqlState ?? String(error);
            }
            expect(onErr, `[${name}] seed=${String(seed)} i=${String(i)} ${sql}`).toBe(pgOut.error);
            expect(offErr, `[${name}] off seed=${String(seed)} i=${String(i)} ${sql}`).toBe(
              pgOut.error,
            );
            const pgAll = (await pair.postgres(allSql)) as Outcome;
            const onAll = (await pair.engine(allSql)) as Outcome;
            const offAll = await runOnOffCore(pair, off, allSql, []);
            expect(onAll.rows, `[${name}] table state vs PG`).toEqual(pgAll.rows);
            expect(offAll.rows, `[${name}] table state vs off`).toEqual(pgAll.rows);
          } else {
            const onOut = (await pair.engine(sql, bound)) as Outcome;
            const offOut = await runOnOffCore(pair, off, sql, bound);
            cold = false;
            expect(
              outcomesMatch(onOut, pgOut, true),
              `PG diff [${name}] seed=${String(seed)} i=${String(i)} ${sql}\npg=${JSON.stringify(pgOut)}\non=${JSON.stringify(onOut)}`,
            ).toBe(true);
            expect(
              outcomesMatch(onOut, offOut, true),
              `OFF diff [${name}] seed=${String(seed)} i=${String(i)} ${sql}\non=${JSON.stringify(onOut)}\noff=${JSON.stringify(offOut)}`,
            ).toBe(true);
          }
        }
        await pair.core.harness.path.quiesce();
        expect(pair.core.harness.governor.loanedBytes).toBe(0);
        await off.harness.path.quiesce();
        expect(off.harness.governor.loanedBytes).toBe(0);
      } finally {
        await pair.close();
        await off.close();
      }
      expect(pair.core.harness.governor.usedBytes).toBe(0);
      expect(off.harness.governor.usedBytes).toBe(0);

      // Public owner check: explicit transaction + rolled-back ALTER TABLE ADD COLUMN DEFAULT
      // followed by a wide default reusing the same schemaVersion and column id.
      const owner = await publicOwner({ capBytes: 32 * 1024 * 1024 });
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      try {
        await db.execute("CREATE TABLE ddl_t (id int primary key, k int)");
        await db.execute("CREATE INDEX ddl_t_k ON ddl_t (k)");
        await db.execute("INSERT INTO ddl_t SELECT g, g % 5 FROM generate_series(1, 120) x(g)");

        await db.execute("BEGIN");
        reach.reach("inside transaction");
        const inTx = (
          await db.query(
            "SELECT id FROM ddl_t WHERE k = (SELECT k FROM ddl_t WHERE id = 2) ORDER BY id LIMIT 5",
          )
        ).rows();
        expect(inTx).toEqual([{ id: 2 }, { id: 7 }, { id: 12 }, { id: 17 }, { id: 22 }]);
        await db.execute("ALTER TABLE ddl_t ADD COLUMN note text DEFAULT 'x'");
        expect(
          (await db.query("SELECT upper(note) AS u, id FROM ddl_t ORDER BY id LIMIT 1")).rows(),
        ).toEqual([{ u: "X", id: 1 }]);
        await db.execute("ROLLBACK");
        reach.reach("rolled-back DDL");

        const wide = "y".repeat(60_000);
        await db.execute(`ALTER TABLE ddl_t ADD COLUMN note text DEFAULT '${wide}'`);
        const afterDdl = (
          await db.query("SELECT id, note FROM ddl_t ORDER BY id")
        ).rows() as Array<{
          id: number;
          note: string;
        }>;
        expect(afterDdl).toHaveLength(120);
        expect(afterDdl[0]?.note.length).toBe(60_000);
        expect((await db.query("SELECT length(max(note)) AS len FROM ddl_t")).rows()).toEqual([
          { len: 60_000 },
        ]);
      } finally {
        await db.close().catch(() => undefined);
        await owner.close();
      }
    },
    120_000,
  );

  it.each(SEEDS)(
    "matches PGlite and fastPoint=false across physical types, NULLs, limits, and scalar subqueries (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rnd = mulberry32(seed ^ 0x51a7);
      const int = (n: number) => Math.floor(rnd() * n);
      const pick = <X>(items: readonly X[]): X => {
        const value = items[int(items.length)];
        if (value === undefined) throw new RangeError("Empty choice list");
        return value;
      };
      type T =
        | "int4"
        | "int8"
        | "text"
        | "numeric"
        | "uuid"
        | "date"
        | "float8"
        | "bool"
        | "timestamp"
        | "bpchar";
      const cols: Record<string, T> = {
        id: "int4",
        k: "int4",
        b: "int8",
        s: "text",
        n: "numeric",
        u: "uuid",
        d: "date",
        f: "float8",
        o: "bool",
        ts: "timestamp",
        ch: "bpchar",
      };
      const decl: Record<string, string> = {
        b: "bigint",
        s: "text",
        n: "numeric(12,2)",
        u: "uuid",
        d: "date",
        f: "double precision",
        o: "boolean",
        ts: "timestamp",
        ch: "varchar(4)",
        k: "int",
      };
      const mem = pick([16, 64, 4096]);
      const pair = await PostgresPair.open(mem);
      const off = await new StorageCore(mem, undefined, undefined, { fastPoint: false }).open();
      const uuid = (i: number) => `00000000-0000-4000-8000-${String(i).padStart(12, "0")}`;
      const lit = (t: T): string => {
        if (int(14) === 0) return "NULL";
        switch (t) {
          case "int4":
            return pick(["0", "1", "2", "3", "5", "7", "11", "-1", "2147483647", "19", "24"]);
          case "int8":
            return pick([
              "0",
              "1",
              "2",
              "3",
              "9007199254740993",
              "-9223372036854775808",
              "9223372036854775807",
              "9007199254740992",
            ]);
          case "text":
            return pick(["''", "'a'", "'b'", "'a '", "'é'", "'B'", "'zz'"]);
          case "numeric":
            return pick(["0", "1", "1.5", "2.00", "-0.0", "3.25"]);
          case "uuid":
            return `'${uuid(int(6))}'::uuid`;
          case "date":
            return `${pick(["'2024-01-01'", "'2024-02-29'", "'1999-12-31'"])}::date`;
          case "float8":
            return `${pick(["0", "-0.0", "1.5", "'NaN'", "'Infinity'", "2", "1e300"])}::double precision`;
          case "bool":
            return pick(["true", "false"]);
          case "timestamp":
            return `${pick(["'2024-01-01 00:00:00'", "'2024-02-29 12:00:00.123456'"])}::timestamp`;
          case "bpchar":
            return pick(["'a'", "'a  '", "'ab'", "''", "'abcd'"]);
        }
      };
      const both = async (sql: string): Promise<void> => {
        const e = (await pair.postgres(sql)) as Outcome;
        const a = (await pair.engine(sql)) as Outcome;
        await off.execute(sql).catch(() => undefined);
        expect(a.error === undefined, sql).toBe(e.error === undefined);
      };

      try {
        const idx: string[] = [];
        for (const t of ["t", "p"]) {
          await both(
            `CREATE TABLE ${t} (id int primary key, ${Object.entries(decl)
              .map(([c, d]) => `${c} ${d}`)
              .join(", ")})`,
          );
          for (const c of Object.keys(decl)) {
            if (int(3) > 0) {
              idx.push(`${t}_${c}`);
              await both(`CREATE INDEX ${t}_${c} ON ${t} (${c})`);
            }
          }
          if (int(2) === 0) await both(`CREATE INDEX ${t}_kid ON ${t} (k, id)`);
        }
        let next = 0;
        const insertRows = async (t: string, n: number) => {
          const rows = Array.from(
            { length: n },
            () =>
              `(${String(next++)}, ${Object.keys(decl)
                .map((c) =>
                  c === "k" ? pick(["1", "2", "3", "5", "7", "NULL"]) : lit(cols[c] ?? "int4"),
                )
                .join(", ")})`,
          );
          await both(
            `INSERT INTO ${t} (id, ${Object.keys(decl).join(", ")}) VALUES ${rows.join(", ")}`,
          );
        };
        await insertRows("t", 20 + int(45));
        next = 0;
        await insertRows("p", 5 + int(25));
        next = 100;

        let params: ParameterValue[] = [];
        const par = (t: T): string => {
          const v: Record<T, readonly ParameterValue[]> = {
            int4: [0, 1, 2, 3, 7, null, 2147483647, -1],
            int8: [1n, 9007199254740993n, 2n, null, -9223372036854775808n],
            text: ["a", "b", "", "a ", "zz", null],
            numeric: ["1.5", "2.00", 1, "1.50", null, "0"],
            uuid: [uuid(1), uuid(3), null],
            date: ["2024-01-01", "2024-02-29"],
            float8: [1.5, -0, 0, Number.NaN, 2, null],
            bool: [true, false, null],
            timestamp: ["2024-01-01 00:00:00"],
            bpchar: ["a", "a  ", "ab", "abcd"],
          };
          params.push(pick(v[t]));
          const cast: Record<T, string> = {
            int4: "int",
            int8: "bigint",
            text: "text",
            numeric: "numeric",
            uuid: "uuid",
            date: "date",
            float8: "double precision",
            bool: "bool",
            timestamp: "timestamp",
            bpchar: "text",
          };
          return int(3) === 0 && t !== "int8" && t !== "text" && t !== "bpchar"
            ? `$${String(params.length)}`
            : `$${String(params.length)}::${cast[t]}`;
        };
        const near: Partial<Record<T, readonly T[]>> = {
          int4: ["int4", "int4", "int8", "numeric", "float8"],
          int8: ["int8", "int4", "int8"],
          numeric: ["numeric", "int4"],
          text: ["text", "text", "bpchar"],
          bpchar: ["bpchar", "text"],
          float8: ["float8", "int4", "numeric"],
        };
        const val = (t: T, allowSub: boolean): string => {
          const r = int(10);
          const vt = pick(near[t] ?? [t]);
          if (r < 4) return lit(vt);
          if (r < 7) return par(vt);
          return allowSub ? `(${scalar(vt)})` : lit(vt);
        };
        const colOf = (t: T) => pick(Object.keys(cols).filter((c) => cols[c] === t));
        const where = (allowSub: boolean, tab: string): string => {
          const c = int(3) === 0 ? "id" : pick(Object.keys(cols));
          const t = cols[c] ?? "int4";
          const r = int(12);
          if (r < 6) return `${tab}.${c} = ${val(t, allowSub)}`;
          if (r < 8) return `${tab}.${c} ${pick([">", ">=", "<", "<="])} ${val(t, allowSub)}`;
          if (r < 10)
            return `${tab}.${c} ${pick([">", ">="])} ${val(t, allowSub)} AND ${tab}.${c} ${pick(["<", "<="])} ${val(t, allowSub)}`;
          if (r < 11) return `${tab}.${c} IN (${val(t, allowSub)}, ${val(t, allowSub)}, ${lit(t)})`;
          return `${tab}.k = ${val("int4", allowSub)} AND ${tab}.id ${pick(["=", ">", "<="])} ${val("int4", allowSub)}`;
        };
        const tail = (order: string | null): string => {
          let s = order === null ? "" : ` ORDER BY ${order}`;
          if (order !== null && int(2) === 0) {
            if (int(5) > 0)
              s += ` LIMIT ${int(4) === 0 ? par("int4").replace(/::.*/u, "") : pick(["0", "1", "2", "5", "NULL"])}`;
            if (int(3) === 0)
              s += ` OFFSET ${int(4) === 0 ? par("int4").replace(/::.*/u, "") : pick(["0", "1", "3", "100"])}`;
          }
          return s;
        };
        function scalar(t: T): string {
          const tab = pick(["t", "p"]);
          const r = int(12);
          if (r < 1 && (t === "int8" || t === "int4"))
            return `SELECT count(*) FROM ${tab} WHERE ${where(false, tab)}`;
          if (r < 2) return `SELECT ${lit(t)} FROM ${tab} WHERE ${where(false, tab)}`;
          const c = colOf(t);
          if (r < 4 && t === "int4")
            return `SELECT 10 / (k - 2) FROM ${tab} WHERE id = ${String(int(20))}`;
          if (r < 9)
            return `SELECT ${c} FROM ${tab} WHERE id = ${pick([lit("int4"), par("int4"), String(int(30)), String(int(30))])}`;
          return `SELECT ${c} FROM ${tab} WHERE ${where(int(3) === 0, tab)}${int(3) > 0 ? tail("id") : ""}`;
        }
        const select = (): string => {
          const tab = pick(["t", "p"]);
          const r = int(20);
          if (r > 13) {
            const c = pick(["id", "k", "b", "s", "n", "d"]);
            const vt = cols[c] ?? "int4";
            const op = pick(["=", "=", ">=", "<", ">"]);
            const v = pick([() => lit(vt), () => par(vt), () => `(${scalar(vt)})`])();
            const extra = pick([
              "",
              "",
              `, (${scalar(pick(["int4", "int8", "text", "numeric", "date"] as const))})`,
              `, ${lit("int4")}`,
            ]);
            return int(3) === 0
              ? `SELECT count(*)${extra} FROM ${tab} WHERE ${c} ${op} ${v}`
              : `SELECT id, ${pick(["s", "b", "n", "d", "k", "f", "u", "ts"])}${extra} FROM ${tab} WHERE ${c} ${op} ${v}${tail(op === "=" ? "id" : `${c}, id`)}`;
          }
          const item = () => {
            const q = int(10);
            const t = pick(Object.values(cols));
            return q < 6
              ? pick(Object.keys(cols))
              : q < 7
                ? lit(t)
                : q < 8
                  ? par(t)
                  : `(${scalar(t)})`;
          };
          const items = Array.from({ length: 1 + int(4) }, item);
          if (r < 2)
            return `SELECT ${items.map((x) => (x in cols ? lit(cols[x] ?? "int4") : x)).join(", ")}`;
          if (r < 5)
            return `SELECT ${[...items.filter((x) => !(x in cols)), "count(*)"].join(", ")} FROM ${tab} WHERE ${where(true, tab)}`;
          if (r < 6)
            return `WITH q AS (SELECT * FROM ${tab} WHERE ${where(true, tab)}) SELECT id, k, (${scalar("text")}) FROM q ORDER BY id`;
          if (r < 7)
            return `SELECT id, (SELECT x.s FROM p x WHERE x.id = ${tab}.k) FROM ${tab} WHERE ${where(true, tab)} ORDER BY id`;
          const one = int(3) === 0;
          return `SELECT ${items.join(", ")} FROM ${tab} WHERE ${where(true, tab)}${tail(one ? pick(["k", "id DESC", "s, id", "b DESC, id", "f, id", "d DESC NULLS LAST, id"]) : "id")}`;
        };

        for (let i = 0; i < 80; i++) {
          const action = int(16);
          if (action === 0) await insertRows(pick(["t", "p"]), 1 + int(15));
          else if (action === 1)
            await both(
              `DELETE FROM ${pick(["t", "p"])} WHERE id % ${String(3 + int(9))} = ${String(int(3))}`,
            );
          else if (action === 2)
            await both(
              `UPDATE ${pick(["t", "p"])} SET k = ${pick(["1", "2", "3", "NULL", "id"])}, s = ${lit("text")}, b = ${lit("int8")} WHERE id % ${String(2 + int(7))} = 0`,
            );
          else if (action === 3) {
            await pair.store();
            await off.harness.path.recycleLog();
            await off.harness.path.quiesce();
          } else if (action === 4 && int(3) === 0) {
            await pair.core.reopen();
            await off.reopen();
          } else if (action === 5 && int(4) === 0 && idx.length > 0) {
            const dropped = idx.splice(int(idx.length), 1)[0];
            if (dropped !== undefined) await both(`DROP INDEX ${dropped}`);
          }

          params = [];
          let sql = select();
          const seen = [...new Set([...sql.matchAll(/\$(\d+)/gu)].map((m) => Number(m[1])))].sort(
            (a, b) => a - b,
          );
          sql = sql.replace(
            /\$(\d+)/gu,
            (_, m: string) => `$${String(seen.indexOf(Number(m)) + 1)}`,
          );
          const bound = seen.map((u) => params[u - 1] ?? null);

          let pgOut: Outcome;
          try {
            pgOut = (await pair.postgres(sql, bound)) as Outcome;
          } catch {
            continue;
          }
          if (pgOut.error === "21000") reach.reach("cardinality 21000");

          try {
            const lowered = pair.core.lowerer.lower(sql, pair.core.context());
            if (lowered.kind === "query") {
              const fast = compileFastPoint(lowered.plan);
              if (fast !== null) {
                if (fast.kind === "rows") reach.reach("fast path rows");
                else if (fast.kind === "count") reach.reach("fast path count");
                if (lowered.plan.initPlans.length > 0) reach.reach("fast path initPlan");
              }
            }
          } catch {
            // Refused queries are verified against PGlite below.
          }

          const onOut = (await pair.engine(sql, bound)) as Outcome;
          const offOut = await runOnOffCore(pair, off, sql, bound);
          const partial = / ORDER BY (k|f, id)( |$)/u.test(sql) || !sql.includes("ORDER BY");
          const okPg =
            outcomesMatch(onOut, pgOut, !partial) ||
            (partial &&
              /LIMIT|OFFSET/u.test(sql) &&
              onOut.error === undefined &&
              pgOut.error === undefined);
          const okOff =
            (outcomesMatch(onOut, offOut, !partial) &&
              JSON.stringify(onOut.names) === JSON.stringify(offOut.names)) ||
            (partial &&
              /LIMIT|OFFSET/u.test(sql) &&
              onOut.error === undefined &&
              offOut.error === undefined);
          expect(
            okPg,
            `PG diff seed=${String(seed)} i=${String(i)} ${sql}\npg=${JSON.stringify(pgOut)}\non=${JSON.stringify(onOut)}`,
          ).toBe(true);
          expect(
            okOff,
            `OFF diff seed=${String(seed)} i=${String(i)} ${sql}\non=${JSON.stringify(onOut)}\noff=${JSON.stringify(offOut)}`,
          ).toBe(true);
        }

        await pair.core.harness.path.quiesce();
        expect(pair.core.harness.governor.loanedBytes).toBe(0);
        await off.harness.path.quiesce();
        expect(off.harness.governor.loanedBytes).toBe(0);
      } finally {
        await pair.close();
        await off.close();
      }
      expect(pair.core.harness.governor.usedBytes).toBe(0);
      expect(off.harness.governor.usedBytes).toBe(0);
    },
    120_000,
  );
});
