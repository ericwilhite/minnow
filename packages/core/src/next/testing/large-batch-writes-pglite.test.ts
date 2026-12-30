/**
 * Random write batches of 1..3,000 rows with conflicts at every position (including past
 * `MODIFY_ROWS` = 256 and `BATCH_ROWS` = 2,048), all constraint/rule/trigger/FTS kinds,
 * compared against PostgreSQL (PGlite).
 *
 * Law (PostgreSQL, INSERT / ON CONFLICT / UPDATE): a multi-row write produces the same final
 * rows, RETURNING rows, affected row counts, secondary index results, FTS matches, trigger
 * effects, and error SQLSTATEs regardless of batch size or conflict placement; no fixed-row
 * output buffer may be indexed past its allocated capacity.
 *
 * Limits:
 * - `db.update()` visits keys in table/engine order rather than input array order, so trigger
 *   rows once a `db.update()` has run are compared as a multiset.
 * - Sequence values are not compared after a failed statement (PostgreSQL advances sequences
 *   before statement abort).
 * - Where a batch contains two distinct errors, Minnow and PostgreSQL may report either first.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, LARGE_BATCH_WRITES_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const reach = createReach("large batch writes", LARGE_BATCH_WRITES_REACH);

afterAll(() => {
  reach.assertReached();
});

type CellValue = string | number | boolean | null;
type RowObj = Record<string, CellValue>;

interface ColDef {
  readonly n: string;
  readonly t: string;
  readonly d?: string;
  readonly nn?: boolean;
  readonly v: (x: number) => CellValue;
}

interface Guard {
  readonly column: string;
  readonly operator: "<" | ">=" | "is" | "<>" | "=";
  readonly value: CellValue;
}

function errorCode(error: unknown): string {
  if (typeof error === "object" && error !== null) {
    const rec = error as { sqlState?: unknown; code?: unknown; name?: unknown };
    const candidate = rec.sqlState ?? rec.code ?? rec.name;
    if (typeof candidate === "string" || typeof candidate === "number") return String(candidate);
  }
  return "ERROR";
}

function cellToString(v: unknown): string | null {
  if (v === null || v === undefined) return null;
  if (typeof v === "string" || typeof v === "number" || typeof v === "boolean") return String(v);
  if (typeof v === "bigint") return v.toString();
  return JSON.stringify(v);
}

function normalizeRows(rows: ReadonlyArray<Record<string, unknown>>): string[] {
  return rows.map((row) => JSON.stringify(Object.values(row).map(cellToString)));
}

function sqlLiteral(v: CellValue): string {
  if (v === null) return "NULL";
  if (typeof v === "string") return `'${v}'`;
  return String(v);
}

function atIndex<T>(arr: readonly T[], idx: number): T {
  const value = arr[idx];
  if (value === undefined) throw new RangeError(`Missing element at index ${String(idx)}`);
  return value;
}

const SEEDS = seedsFor(
  "next-large-batch-writes",
  [0x8b01, 0x8b02, 0x8b03, 0x8b04, 0x8b05, 0x8b06, 0x8b07, 0x8b08, 0x8b09, 0x8b0a, 0x8b0b, 0x8b0c],
);

it.each(SEEDS)(
  "large random write batches match PGlite across conflict placements and rules (seed %i)",
  async (seed) => {
    reach.beginHistory();
    const r = mulberry32(seed);
    const ri = (n: number): number => Math.floor(r() * n);
    const pick = <T>(a: readonly T[]): T => atIndex(a, ri(a.length));
    const yes = (p: number): boolean => r() < p;

    const key = pick(["int", "text", "comp"] as const);
    const f = {
      check: yes(0.5),
      gen: yes(0.5),
      genU: yes(0.25),
      genC: yes(0.25),
      uq: yes(0.4),
      uq2: yes(0.5),
      fk: yes(0.35),
      child: yes(0.15),
      trig: yes(0.25),
      fts: yes(0.4),
      idx: yes(0.5),
      wide: yes(0.2),
      seq: yes(0.15),
      bool: yes(0.3),
    };
    if (f.child && key === "comp") f.child = false;

    const pk = key === "comp" ? ["k", "k2"] : ["k"];
    const kt = key === "text" ? "TEXT" : "INT";
    const kf = (x: number): CellValue =>
      key === "text" ? `k${String(x).padStart(6, "0")}${"z".repeat(x % 5)}` : x;
    const word = (): string => `w${String(ri(40))}`;

    const cols: ColDef[] = [
      { n: "n", t: "INT", d: "7", nn: true, v: () => ri(900) },
      {
        n: "a",
        t: "TEXT",
        d: "'def w3'",
        v: () => (yes(0.15) ? null : `${word()} ${word()} ${"q".repeat(ri(30))}`),
      },
      {
        n: "m",
        t: "NUMERIC(10,2)",
        d: "1.50",
        v: () => (yes(0.15) ? null : `${String(ri(1e6))}.${String(10 + ri(89))}`),
      },
      { n: "x", t: "INT", v: () => (yes(0.2) ? null : ri(1000)) },
    ];
    if (f.bool) cols.push({ n: "b", t: "BOOLEAN", v: () => pick([true, false, null]) });
    if (f.uq) cols.push({ n: "u", t: "TEXT", v: (x) => (yes(0.1) ? null : `u${String(x)}`) });
    if (f.uq2) {
      cols.push(
        { n: "p", t: "INT", nn: true, v: (x) => x % 97 },
        { n: "q", t: "TEXT", nn: true, v: (x) => `q${String(Math.floor(x / 97))}` },
      );
    }
    if (f.fk) cols.push({ n: "r", t: "INT", v: () => (yes(0.2) ? null : ri(60)) });
    if (f.wide) {
      for (let i = 0; i < 12; i++) {
        cols.push({
          n: `y${String(i)}`,
          t: "TEXT",
          v: () => (yes(0.3) ? null : `y${String(ri(1e6))}`),
        });
      }
    }

    const gens = [
      ...(f.gen ? ["g TEXT GENERATED ALWAYS AS (coalesce(a, '-') || ':' || n::text) STORED"] : []),
      ...(f.genU
        ? [
            "gu TEXT GENERATED ALWAYS AS (k::text || '#') STORED" +
              (key === "comp" ? "" : " UNIQUE"),
          ]
        : []),
      ...(f.genC
        ? ["gc INT GENERATED ALWAYS AS (n * 2 + coalesce(x, 0)) STORED CHECK (gc < 2990)"]
        : []),
    ];
    const body =
      `(k ${kt} NOT NULL${key === "comp" ? ", k2 INT NOT NULL" : ""}, ` +
      cols
        .map((c) => `${c.n} ${c.t}${c.nn ? " NOT NULL" : ""}${c.d ? ` DEFAULT ${c.d}` : ""}`)
        .join(", ") +
      (f.seq ? ", s INT DEFAULT nextval('sq')" : "") +
      (gens.length > 0 ? `, ${gens.join(", ")}` : "") +
      `, PRIMARY KEY (${pk.join(", ")})` +
      (f.uq ? ", UNIQUE (u)" : "") +
      (f.uq2 ? ", UNIQUE (p, q)" : "") +
      (f.check ? ", CHECK (n < 950), CHECK (x IS NULL OR x < 5000)" : "") +
      (f.fk ? ", FOREIGN KEY (r) REFERENCES par(id)" : "") +
      ")";

    const ddl = [
      ...(f.seq ? ["CREATE SEQUENCE sq"] : []),
      "CREATE TABLE par (id INT PRIMARY KEY)",
      "INSERT INTO par SELECT x FROM generate_series(0, 59) s(x)",
      `CREATE TABLE t ${body}`,
      ...(f.idx ? ["CREATE INDEX ix ON t (n, a)", "CREATE INDEX im ON t (m)"] : []),
      ...(f.child
        ? [`CREATE TABLE ch (id INT PRIMARY KEY, tk ${kt} REFERENCES t(k) ON DELETE CASCADE)`]
        : []),
      "CREATE TABLE au (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, op TEXT, k TEXT, o INT, w INT)",
    ];
    const triggers = [
      ["ti", "INSERT", "INSERT INTO au (op, k, o, w) VALUES ('i', NEW.k::text, NULL, NEW.n)"],
      ["tu", "UPDATE", "INSERT INTO au (op, k, o, w) VALUES ('u', NEW.k::text, OLD.n, NEW.n)"],
    ] as const;

    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 256 << 20,
    });
    const pg = await PGlite.create();
    try {
      for (const q of ddl) {
        await db.execute(q);
        await pg.exec(q);
      }
      if (f.fts) await db.query("SELECT k FROM t WHERE MATCH(a) AGAINST 'w3'");
      if (f.trig) {
        for (const [n, ev, b] of triggers) {
          await db.execute(`CREATE TRIGGER ${n} AFTER ${ev} ON t FOR EACH ROW BEGIN ${b}; END`);
          await pg.exec(
            `CREATE FUNCTION f${n}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${b}; RETURN NULL; END $$; ` +
              `CREATE TRIGGER ${n} AFTER ${ev} ON t FOR EACH ROW EXECUTE FUNCTION f${n}()`,
          );
        }
      }

      const allCols = [
        ...pk,
        ...cols.map((c) => c.n),
        ...(f.seq ? ["s"] : []),
        ...(f.gen ? ["g"] : []),
        ...(f.genU ? ["gu"] : []),
        ...(f.genC ? ["gc"] : []),
      ];
      const selectAll = `SELECT ${allCols.map((n) => `${n}::text AS ${n}`).join(", ")} FROM t`;
      const types: Record<string, string> = {
        k: kt,
        k2: "INT",
        ...Object.fromEntries(cols.map((c) => [c.n, c.t])),
      };
      const typeOf = (name: string): string => types[name] ?? "TEXT";

      const batchSize = (): number =>
        yes(0.45)
          ? pick([255, 256, 257, 300, 511, 513, 1000, 2047, 2048, 2049, 2305, 3000])
          : yes(0.5)
            ? 1 + ri(3000)
            : 1 + ri(300);

      let updated = false;
      let used: number[] = [];
      let next = 1;
      const seen = new Set<number>();

      for (let step = 0; step < 7; step++) {
        const kind =
          step === 0
            ? "insert"
            : pick([
                "upsert",
                "upsert",
                "upsert",
                "upsert",
                "insert",
                "ignore",
                "update",
                "arb",
                "arbno",
              ] as const);
        const n = batchSize();
        const fresh = (): number => {
          next += 1 + (yes(0.02) ? ri(20) : 0);
          return next;
        };

        const pat = pick([
          "one",
          "few",
          "half",
          "all",
          "none",
          "tail",
          "head",
          "block",
          "edge",
        ] as const);
        const at = ri(n);
        const from = ri(n);
        const to = from + ri(n);
        const meets = (i: number): boolean =>
          pat === "one"
            ? i === at
            : pat === "few"
              ? yes(0.01)
              : pat === "half"
                ? yes(0.5)
                : pat === "all"
                  ? true
                  : pat === "tail"
                    ? i >= at
                    : pat === "head"
                      ? i <= at
                      : pat === "block"
                        ? i >= from && i < to
                        : pat === "edge"
                          ? i % 256 === 0 || i % 256 === 255
                          : false;

        const stock = used.slice();
        for (let i = stock.length - 1; i > 0; i--) {
          const j = ri(i + 1);
          const si = atIndex(stock, i);
          const sj = atIndex(stock, j);
          stock[i] = sj;
          stock[j] = si;
        }
        if (yes(0.5)) stock.sort((p, q) => q - p);
        const ids = Array.from({ length: n }, (_, i) => {
          if ((kind === "update" || (step > 0 && meets(i))) && stock.length > 0) {
            const popped = stock.pop();
            if (popped !== undefined) return popped;
          }
          return fresh();
        });
        const hits = ids.map((x, i) => (seen.has(x) ? i : -1)).filter((i) => i >= 0);

        const omit = new Set(
          cols
            .filter((c) => (c.d !== undefined || !c.nn) && yes(kind === "update" ? 0.4 : 0.15))
            .map((c) => c.n),
        );
        if (kind === "arb" || kind === "arbno") {
          if (yes(0.5)) omit.delete("u");
        }
        const live = cols.filter((c) => !omit.has(c.n));
        if ((kind === "update" || kind === "upsert") && live.length === 0) continue;

        const rows: RowObj[] = ids.map((x) => {
          const o: RowObj = { k: kf(x) };
          if (key === "comp") o.k2 = x % 3;
          for (const c of live) o[c.n] = c.v(x);
          return o;
        });

        let inj = "";
        if (!f.seq && yes(0.22)) {
          const p = pick([0, n - 1, ri(n), Math.min(n - 1, 256)]);
          const z = atIndex(rows, p);
          inj = pick(["dup", "null", "check", "fk", "uq", "gc"]);
          if (inj === "dup" && n > 1) {
            const other = atIndex(rows, (p + 1 + ri(n - 1)) % n);
            z.k = other.k ?? null;
            if ("k2" in z) z.k2 = other.k2 ?? null;
          } else if (inj === "null" && "n" in z) z.n = null;
          else if (inj === "check" && f.check && "n" in z) z.n = 951;
          else if (inj === "fk" && f.fk && "r" in z) z.r = 77;
          else if (inj === "uq" && f.uq && "u" in z && n > 1) {
            z.u = atIndex(rows, (p + 1) % n).u ?? null;
          } else if (inj === "gc" && f.genC && "x" in z) z.x = 2990;
          else inj = "";
        }

        const names = [...pk, ...live.map((c) => c.n)];
        const guards: Guard[] = [
          { column: "n", operator: "<", value: 450 },
          { column: "x", operator: ">=", value: 300 },
          { column: "a", operator: "is", value: null },
          { column: "m", operator: "<>", value: "1.50" },
          ...(f.bool ? [{ column: "b", operator: "=" as const, value: true }] : []),
        ];
        const guard = kind === "upsert" && yes(0.4) ? pick(guards) : null;
        const ret =
          !(f.trig && kind === "update") && yes(0.25)
            ? ["k", ...(f.gen ? ["g"] : []), "n", ...(f.seq ? ["s"] : [])]
            : null;

        const src = `SELECT ${names.map((name) => `(z.v ->> '${name}')::${typeOf(name)}`).join(", ")} FROM json_array_elements($1::json) AS z(v)`;
        const setc = live.map((c) => `${c.n} = EXCLUDED.${c.n}`).join(", ");
        const rt = ret ? ` RETURNING ${ret.join(", ")}` : "";
        const arb =
          f.uq2 && live.some((c) => c.n === "p")
            ? "p, q"
            : f.uq && live.some((c) => c.n === "u")
              ? "u"
              : pk.join(", ");
        const upc = live.filter((c) => c.n !== "u" && c.n !== "p" && c.n !== "q");
        const sqlArb =
          `INSERT INTO t (${names.join(", ")}) ${src} ON CONFLICT ` +
          (kind === "arbno"
            ? `(${arb}) DO NOTHING`
            : `(${arb}) DO UPDATE SET ${[
                ...upc.map((c) =>
                  c.n === "x" ? "x = coalesce(t.x, 0) + 1" : `${c.n} = EXCLUDED.${c.n}`,
                ),
                ...(upc.some((c) => c.n === "x") ? [] : ["x = t.n"]),
              ].join(", ")}${step % 2 === 1 ? " WHERE t.n < 600" : ""}`) +
          rt;
        const pgSql =
          kind === "update"
            ? `UPDATE t SET ${live.map((c) => `${c.n} = z.${c.n}::${c.t}`).join(", ")} ` +
              `FROM json_to_recordset($1::json) AS z(${names.map((name) => `${name} text`).join(", ")}) ` +
              `WHERE ${pk.map((name) => `t.${name} = z.${name}::${typeOf(name)}`).join(" AND ")}` +
              (ret ? ` RETURNING ${ret.map((name) => `t.${name}`).join(", ")}` : "")
            : kind === "arb" || kind === "arbno"
              ? sqlArb
              : `INSERT INTO t (${names.join(", ")}) ${src}` +
                (kind === "insert"
                  ? ""
                  : kind === "ignore"
                    ? " ON CONFLICT DO NOTHING"
                    : ` ON CONFLICT (${pk.join(", ")}) DO ${setc ? `UPDATE SET ${setc}` : "NOTHING"}` +
                      (guard
                        ? ` WHERE t.${guard.column} ${guard.operator} ${sqlLiteral(guard.value)}`
                        : "")) +
                rt;

        const payload = JSON.stringify(rows);
        const context =
          `seed ${String(seed)} step ${String(step)} ${kind} N=${String(n)} ${pat} ` +
          `hits=${String(hits.length)}${hits.length > 0 ? ` [${String(hits[0])}..${String(hits.at(-1))}]` : ""}` +
          `${guard ? ` guard=${guard.column}` : ""}${ret ? " ret" : ""}${inj ? ` inj=${inj}` : ""}`;

        const cInput = yes(0.5)
          ? {
              columns: Object.fromEntries(
                names.map((name) => [name, rows.map((z) => z[name] ?? null)]),
              ),
            }
          : rows;
        const inTx = yes(0.25);
        const back = inTx && yes(0.3);

        const runMinnow = async (
          target: Pick<MinnowDatabase, "execute" | "insert" | "upsert" | "update">,
        ) => {
          if (kind === "arb" || kind === "arbno") return target.execute(sqlArb, [payload]);
          if (kind === "insert" || kind === "ignore") {
            return target.insert("t", cInput, {
              ...(ret ? { returning: ret } : {}),
              ...(kind === "ignore" ? { ignoreConflicts: true } : {}),
            });
          }
          if (kind === "upsert") {
            return target.upsert("t", cInput, {
              ...(ret ? { returning: ret } : {}),
              ...(guard ? { conflictWhere: guard } : {}),
            });
          }
          return target.update("t", cInput, { ...(ret ? { returning: ret } : {}) });
        };

        let mr: { affectedRows: number | null; rows(): Array<Record<string, unknown>> } | undefined;
        let pr: { affectedRows?: number; rows: Array<Record<string, unknown>> } | undefined;
        let me = "";
        let pe = "";
        try {
          mr = inTx
            ? await db.transaction(async (tx) => {
                const res = await runMinnow(tx);
                if (back) throw Object.assign(new Error("back"), { code: "BACK" });
                return res;
              })
            : await runMinnow(db);
        } catch (error: unknown) {
          me = errorCode(error);
        }
        try {
          pr = inTx
            ? await pg.transaction(async (tx) => {
                const res = await tx.query<Record<string, unknown>>(pgSql, [payload]);
                if (back) throw Object.assign(new Error("back"), { code: "BACK" });
                return res;
              })
            : await pg.query<Record<string, unknown>>(pgSql, [payload]);
        } catch (error: unknown) {
          pe = errorCode(error);
        }

        if (hits.some((h) => h > 255)) reach.reach("conflict past place 255");
        if (hits.length > 256) reach.reach("more than 256 conflicts in one batch");
        if (guard && hits.some((h) => h > 255)) reach.reach("conflictWhere past place 255");
        if (ret && n > 256) reach.reach("RETURNING on batch past 256");
        if ((f.check || f.gen || f.genC || f.genU) && n > 256) {
          reach.reach("rules or generated column past 256");
        }
        if (f.fts && n > 256) reach.reach("FTS past 256");
        if (f.trig && n > 256) reach.reach("trigger past 256");
        if (f.fk && n > 256) reach.reach("foreign key past 256");
        if (omit.size > 0 && n > 256) reach.reach("omitted defaults past 256");
        if ((kind === "arb" || kind === "arbno") && n > 256) {
          reach.reach("secondary arbiter ON CONFLICT past 256");
        }
        if (kind === "update" && n > 256) reach.reach("db.update() past 256");
        if (back && me === "BACK" && pe === "BACK") reach.reach("rolled back transaction");

        if (me !== pe) {
          const dual = me !== "" && pe !== "" && me !== "BACK" && pe !== "BACK";
          if (!dual) {
            if (kind === "update" && inj === "dup") {
              await pg.exec("DELETE FROM t");
              await db.execute("DELETE FROM t");
              used = [];
              seen.clear();
              continue;
            }
            expect(me, context).toBe(pe);
          }
        }

        if (me === "" && mr !== undefined && pr !== undefined) {
          if (kind !== "update") {
            expect(Number(mr.affectedRows), `${context} affectedRows`).toBe(
              Number(pr.affectedRows),
            );
          }
          if (ret) {
            const mRet = normalizeRows(mr.rows());
            const pRet = normalizeRows(pr.rows);
            if (kind === "update") {
              mRet.sort();
              pRet.sort();
            }
            expect(mRet, `${context} RETURNING`).toEqual(pRet);
          }
        }

        const mTable = normalizeRows((await db.query(selectAll)).rows()).sort();
        const pTable = normalizeRows(
          (await pg.query<Record<string, unknown>>(selectAll)).rows,
        ).sort();
        expect(mTable, `${context} table rows`).toEqual(pTable);

        if (f.trig) {
          const auditSql = "SELECT op, k, o, w FROM au ORDER BY id";
          const mTrig = normalizeRows((await db.query(auditSql)).rows());
          const pTrig = normalizeRows((await pg.query<Record<string, unknown>>(auditSql)).rows);
          if (kind === "update") updated = true;
          if (updated) {
            mTrig.sort();
            pTrig.sort();
          }
          expect(mTrig, `${context} trigger rows`).toEqual(pTrig);
        }

        if (f.fts) {
          for (const w of [word(), "w3"]) {
            const mFts = normalizeRows(
              (await db.query(`SELECT k::text AS k FROM t WHERE MATCH(a) AGAINST '${w}'`)).rows(),
            ).sort();
            const pFts = normalizeRows(
              (
                await pg.query<Record<string, unknown>>(
                  `SELECT k::text AS k FROM t WHERE a ~ '\\m${w}\\M'`,
                )
              ).rows,
            ).sort();
            expect(mFts, `${context} FTS ${w}`).toEqual(pFts);
          }
        }

        if (f.idx) {
          const idxSql = "SELECT k::text AS k FROM t WHERE n >= 100 AND n < 160";
          const mIdx = normalizeRows((await db.query(idxSql)).rows()).sort();
          const pIdx = normalizeRows((await pg.query<Record<string, unknown>>(idxSql)).rows).sort();
          expect(mIdx, `${context} index`).toEqual(pIdx);
        }

        if (me === "") {
          for (const x of ids) {
            if (kind !== "update" && !seen.has(x)) {
              seen.add(x);
              used.push(x);
            }
          }
        }

        if (yes(0.4)) await db.compact();
        if (step === 3 && yes(0.4) && used.length > 0) {
          const c = kf(atIndex(used, ri(used.length)));
          const del = `DELETE FROM t WHERE k > ${sqlLiteral(c)}`;
          await db.execute(del);
          await pg.exec(del);
        }
        // Do not compare sequence values after any failed/rolled-back statement.
        if (f.seq && me !== "") break;
      }

      const integrity = await db.checkIntegrity();
      expect(integrity.ok, `seed ${String(seed)} integrity`).toBe(true);
    } finally {
      await db.close().catch(() => undefined);
      await pg.close();
    }
  },
);
