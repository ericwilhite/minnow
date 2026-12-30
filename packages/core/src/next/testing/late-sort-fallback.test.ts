/**
 * Unified reservation fallback for optional plans (late-materialized wide Top-N) across outer
 * direct plans, outer phased plans (json_agg / hybrid aggregates), expanding plans (concat /
 * repeat), and inner plans (scalar/ARRAY subqueries and materialized CTEs).
 *
 * Law: an optional optimization plan whose initial reservation is refused (synchronously,
 * asynchronously, or after a PreparationWouldWait regrow refusal) must clean up its attempt,
 * close any preparation credit, preserve the exact snapshot, respect cancellation, leak zero
 * grants, and run its smaller ordinary twin with identical results.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach, LATE_SORT_FALLBACK_REACH } from "../../testing/reach.js";
import { PreparationGovernor, PreparationWouldWait } from "../exec/preparation.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1024 * 1024;
const reach = createReach("late-sort-fallback", LATE_SORT_FALLBACK_REACH);

afterAll(() => {
  reach.assertReached();
});

const COLS = Array.from({ length: 18 }, (_, i) => `c${String(i)}`);
const BASE_TOP_N = "SELECT * FROM t ORDER BY k, id LIMIT";
const CAT_LEN = COLS.map((col) => `coalesce(length(z.${col}), 0)`).join(" + ");

function stringifyRows(value: unknown): string {
  return JSON.stringify(value, (_key, v: unknown) => (typeof v === "bigint" ? Number(v) : v));
}

describe("unified reservation fallback for wide Top-N plans", () => {
  it("runs nested json_agg, ARRAY, scalar/outer aggregates, GROUP BY, and expanding projections beside an open cursor at 34..58 MiB", async () => {
    reach.beginHistory();
    const forms: ReadonlyArray<readonly [string, string, readonly number[], number]> = [
      ["plain", `${BASE_TOP_N} 40`, [], 38],
      ["param", `${BASE_TOP_N} $1`, [40], 38],
      ["expr", `SELECT s.*, upper(s.c0) AS up FROM (${BASE_TOP_N} 40) s ORDER BY s.id`, [], 38],
      ["json", `SELECT (SELECT json_agg(z) FROM (${BASE_TOP_N} 4) z) AS j`, [], 34],
      ["array", `SELECT ARRAY(SELECT ${CAT_LEN} FROM (${BASE_TOP_N} 40) z) AS a`, [], 58],
      ["sum", `SELECT (SELECT sum(${CAT_LEN}) FROM (${BASE_TOP_N} 40) z) AS s`, [], 48],
      ["aggTop", `SELECT count(*) AS n, sum(${CAT_LEN}) AS s FROM (${BASE_TOP_N} 40) z`, [], 34],
      [
        "groupTop",
        `SELECT id % 7 AS g, sum(${CAT_LEN}) AS s FROM (${BASE_TOP_N} 40) z GROUP BY 1 ORDER BY 1`,
        [],
        48,
      ],
      ["jsonTop", `SELECT json_agg(z) AS j FROM (${BASE_TOP_N} 4) z`, [], 34],
      ["concat", `SELECT z.*, z.c0 || z.c1 AS cc FROM (${BASE_TOP_N} 40) z ORDER BY id`, [], 38],
      ["repeat", `SELECT z.*, repeat(z.c0, 3) AS cc FROM (${BASE_TOP_N} 40) z ORDER BY id`, [], 38],
    ];

    const load = async (db: MinnowDatabase) => {
      await db.execute(
        `CREATE TABLE t (id INT PRIMARY KEY, k INT, ${COLS.map((c) => `${c} TEXT`).join(", ")})`,
      );
      for (let from = 1; from <= 1200; from += 100) {
        const to = Math.min(1200, from + 99);
        await db.execute(
          `INSERT INTO t SELECT x, x * 7919 % 10007, ${COLS.map(
            (_, i) =>
              `CASE WHEN x % 5 = ${String(i % 5)} THEN NULL ELSE repeat('v', x * ${String(i + 3)} % 300) || x::text END`,
          ).join(", ")} FROM generate_series(${String(from)}, ${String(to)}) s(x)`,
        );
        if (from % 700 === 1) await db.compact();
      }
    };

    const refResults = new Map<string, string>();
    {
      const ref = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 256 * MiB,
      });
      try {
        await load(ref);
        for (const [name, sql, params] of forms) {
          refResults.set(name, stringifyRows((await ref.query(sql, [...params])).tuples()));
        }
      } finally {
        await ref.close();
      }
    }

    const fbCounts = { reserve: 0, restart: 0, "inner-reserve": 0, "inner-restart": 0 };
    QueryRuntime.onReservationFallback = (kind) => {
      fbCounts[kind]++;
    };
    try {
      for (const capMiB of [34, 38, 48, 58] as const) {
        const capForms = forms.filter(([, , , targetCap]) => targetCap === capMiB);
        if (capForms.length === 0) continue;
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: capMiB * MiB,
        });
        try {
          await load(db);
          for (const [name, sql, params] of capForms) {
            const cur = db.cursor("SELECT * FROM t ORDER BY id", [], { prefetchBytes: MiB });
            try {
              const first = await cur.next();
              expect(first.done).toBe(false);
              for (let i = 0; i < 2; i++) {
                const got = stringifyRows((await db.query(sql, [...params])).tuples());
                expect(got, `${name} round ${String(i)} @ ${String(capMiB)} MiB`).toBe(
                  refResults.get(name),
                );
              }
              if (name === "json") reach.reach("cursor-nested-json");
              if (name === "array") reach.reach("cursor-nested-array");
              if (name === "aggTop") reach.reach("cursor-outer-agg");
              if (name === "jsonTop") reach.reach("cursor-outer-json-phase");
              if (name === "concat") reach.reach("cursor-expanding-concat");
            } finally {
              await cur.close();
            }
          }
        } finally {
          await db.close();
        }
      }
      // Prove real cursor contention actually exercised both outer and inner fallbacks.
      expect(fbCounts.reserve + fbCounts.restart).toBeGreaterThan(0);
      expect(fbCounts["inner-reserve"] + fbCounts["inner-restart"]).toBeGreaterThan(0);
    } finally {
      QueryRuntime.onReservationFallback = null;
    }
  }, 120_000);

  it("recovers cleanly from sync/async MemoryAdmissionError and PreparationWouldWait across outer, phased, DML, and inner plans with zero leaks", async () => {
    reach.beginHistory();
    const forms: ReadonlyArray<readonly [string, string, readonly number[]]> = [
      ["plain", `${BASE_TOP_N} 40`, []],
      ["param", `${BASE_TOP_N} $1 OFFSET $2`, [40, 7]],
      ["cte", `WITH w AS MATERIALIZED (${BASE_TOP_N} 40) SELECT * FROM w ORDER BY id`, []],
      [
        "cteTwice",
        `WITH w AS MATERIALIZED (${BASE_TOP_N} 40) SELECT a.*, b.id AS bid FROM w a JOIN w b ON a.id = b.id ORDER BY a.id`,
        [],
      ],
      ["insert", `INSERT INTO u ${BASE_TOP_N} 40 RETURNING *`, []],
      [
        "insertSeq",
        `INSERT INTO s (${["id", "k", ...COLS].join(", ")}) ${BASE_TOP_N} 40 RETURNING n, id`,
        [],
      ],
      [
        "derived",
        `SELECT s.*, o.v FROM (${BASE_TOP_N} 40) s LEFT JOIN o ON o.id = s.id ORDER BY s.id`,
        [],
      ],
      ["expr", `SELECT s.*, upper(s.c0) AS up FROM (${BASE_TOP_N} 40) s ORDER BY s.id`, []],
      ["union", `(${BASE_TOP_N} 20) UNION ALL (${BASE_TOP_N} 20)`, []],
      ["seqInit", `SELECT * FROM (${BASE_TOP_N} 40) s WHERE s.id > (SELECT 3) ORDER BY id`, []],
      ["json", `SELECT (SELECT json_agg(z) FROM (${BASE_TOP_N} 4) z)`, []],
      [
        "array",
        `SELECT ARRAY(SELECT z.id || ${COLS.map((x) => `coalesce(z.${x}, '')`).join(" || ")} FROM (${BASE_TOP_N} 4) z)`,
        [],
      ],
      [
        "scalar",
        `SELECT id, (SELECT count(*) FROM (WITH w AS MATERIALIZED (${BASE_TOP_N} 5) SELECT * FROM w) z WHERE z.id > o.id) AS n FROM o ORDER BY id LIMIT 5`,
        [],
      ],
    ];

    let mode: "" | "Rnow" | "Rlater" | "Snow" | "Slater" = "";
    let injectedHits = 0;
    let sideEffect: (() => Promise<unknown>) | null = null;
    const origReserve = Object.getOwnPropertyDescriptor(QueryRuntime.prototype, "reserve")
      ?.value as typeof QueryRuntime.prototype.reserve;
    const fallbackCounts = {
      reserve: 0,
      restart: 0,
      "inner-reserve": 0,
      "inner-restart": 0,
    };

    const liveGrants = new Map<Grant, number>();
    const keptQueries = () =>
      [...liveGrants]
        .filter(([g]) => g.label.startsWith("query#") && !g.label.includes("/result/"))
        .map(([g, n]) => `${g.label}=${String(n)}`);

    QueryRuntime.onReservationFallback = (kind) => {
      fallbackCounts[kind]++;
      if (kind === "reserve") reach.reach("outer-reserve");
      if (kind === "restart") reach.reach("outer-restart");
      if (kind === "inner-reserve") reach.reach("inner-reserve");
      if (kind === "inner-restart") reach.reach("inner-restart");
    };
    Governor.observeHoldings = (grant, delta) => {
      const next = (liveGrants.get(grant) ?? 0) + delta;
      if (next !== 0) liveGrants.set(grant, next);
      else liveGrants.delete(grant);
    };
    (QueryRuntime.prototype as { reserve: typeof origReserve }).reserve = function (
      this: QueryRuntime,
      ...args: Parameters<typeof origReserve>
    ) {
      if (mode === "" || this.reservationFallback === null) return origReserve.apply(this, args);
      injectedHits++;
      const err = mode.startsWith("R")
        ? new MemoryAdmissionError("query#0/injected", 1e9, 5)
        : new PreparationWouldWait("query#0/injected", 1e12, true, 1, [
            { label: "x", minimumBytes: 1e12, spillable: false },
          ]);
      if (mode.endsWith("now")) throw err;
      const runSide = sideEffect;
      sideEffect = null;
      return (runSide ? runSide() : new Promise((resolve) => setTimeout(resolve, 1))).then(() => {
        throw err;
      });
    };

    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 256 * MiB,
    });
    try {
      for (const name of ["t", "u"]) {
        await db.execute(
          `CREATE TABLE ${name} (id INT PRIMARY KEY, k INT, ${COLS.map((c) => `${c} TEXT`).join(", ")})`,
        );
      }
      await db.execute(
        `CREATE TABLE s (n SERIAL, id INT PRIMARY KEY, k INT, ${COLS.map((c) => `${c} TEXT`).join(", ")})`,
      );
      await db.execute("CREATE TABLE o (id INT PRIMARY KEY, v INT)");
      await db.execute("INSERT INTO o SELECT x, x FROM generate_series(1, 50) s(x)");
      const fill = (a: number, b: number) =>
        db.execute(
          `INSERT INTO t SELECT x, x * 7919 % 10007, ${COLS.map(
            (_, i) =>
              `CASE WHEN x % 5 = ${String(i % 5)} THEN NULL ELSE repeat('v', x * ${String(i + 3)} % 60) || x::text END`,
          ).join(", ")} FROM generate_series(${String(a)}, ${String(b)}) s(x)`,
        );
      await fill(1, 2500);
      await db.compact();
      await fill(2501, 3000);

      for (const [form, sql, params] of forms) {
        const isInsert = form.startsWith("insert");
        const targetTable = form === "insert" ? "u" : "s";
        const stripSerial = (rows: unknown) =>
          form === "insertSeq" && Array.isArray(rows)
            ? (rows as unknown[][]).map((row) => row[1])
            : rows;

        const runOnce = async (
          m: typeof mode,
          how: "alone" | "tx" | "cancel",
        ): Promise<{
          rows: unknown;
          err: unknown;
          hits: number;
          fallbacks: number;
          count: number;
          leaks: string[];
        }> => {
          injectedHits = 0;
          const fbBefore =
            fallbackCounts.reserve +
            fallbackCounts.restart +
            fallbackCounts["inner-reserve"] +
            fallbackCounts["inner-restart"];
          await new Promise((resolve) => setTimeout(resolve, 0));
          const beforeLeaks = keptQueries();
          mode = m;
          const ac = new AbortController();
          if (how === "cancel") {
            sideEffect = async () => {
              ac.abort(new Error("cancelled-in-test"));
              await new Promise((resolve) => setTimeout(resolve, 2));
            };
          }
          const runSql = (client: Pick<MinnowDatabase, "execute" | "query">) => {
            const opts = how === "cancel" ? { signal: ac.signal } : {};
            return (
              isInsert
                ? client.execute(sql, [...params], opts)
                : client.query(sql, [...params], opts)
            ).then((r) => r.tuples());
          };
          let rows: unknown = null;
          let err: unknown = null;
          try {
            rows =
              how === "tx"
                ? await db.transaction(async (tx) => {
                    await tx.execute("UPDATE t SET k = -5 WHERE id = 77");
                    const res = await runSql(tx);
                    await tx.execute("UPDATE t SET k = 999999 WHERE id = 77");
                    return res;
                  })
                : await runSql(db);
          } catch (caught) {
            err = caught;
          } finally {
            mode = "";
            sideEffect = null;
          }
          const count = isInsert
            ? Number((await db.query(`SELECT count(*) FROM ${targetTable}`)).tuples()[0]?.[0] ?? 0)
            : 0;
          if (isInsert) await db.execute(`DELETE FROM ${targetTable}`);
          await new Promise((resolve) => setTimeout(resolve, 2));
          const afterLeaks = keptQueries().filter((entry) => !beforeLeaks.includes(entry));
          const fbAfter =
            fallbackCounts.reserve +
            fallbackCounts.restart +
            fallbackCounts["inner-reserve"] +
            fallbackCounts["inner-restart"];
          return {
            rows,
            err,
            hits: injectedHits,
            fallbacks: fbAfter - fbBefore,
            count,
            leaks: afterLeaks,
          };
        };

        for (const how of ["alone", "tx", "cancel"] as const) {
          const ref = how === "cancel" ? null : await runOnce("", how);
          if (ref !== null) expect(ref.err, `${form} ${how} ref`).toBeNull();
          for (const m of ["Rnow", "Rlater", "Snow", "Slater"] as const) {
            if (how === "cancel" && m.endsWith("now")) continue;
            if (how === "tx") await db.execute("UPDATE t SET k = 77 * 7919 % 10007 WHERE id = 77");
            const res = await runOnce(m, how);
            expect(res.hits, `${form}/${how}/${m} injection hit`).toBeGreaterThan(0);
            expect(res.leaks, `${form}/${how}/${m} leaked grants`).toEqual([]);
            if (how === "cancel") {
              expect(res.err, `${form}/${how}/${m} must reject on cancel`).not.toBeNull();
              expect(res.fallbacks, `${form}/${how}/${m} must not run fallback after cancel`).toBe(
                0,
              );
              expect(res.count, `${form}/${how}/${m} must leave 0 inserted rows`).toBe(0);
              reach.reach("cancel-no-fallback");
            } else {
              expect(res.err, `${form}/${how}/${m} error`).toBeNull();
              expect(res.fallbacks, `${form}/${how}/${m} fallback count`).toBeGreaterThan(0);
              expect(stringifyRows(stripSerial(res.rows)), `${form}/${how}/${m} rows`).toBe(
                stringifyRows(stripSerial(ref?.rows)),
              );
              expect(res.count, `${form}/${how}/${m} insert count`).toBe(ref?.count);
            }
          }
        }
      }

      await db.query("SELECT 1");
      await new Promise((resolve) => setTimeout(resolve, 20));
      const stats = await db.memoryStats();
      expect(stats.waitingRequests).toBe(0);
      expect(stats.loanedBytes).toBe(0);
      expect(keptQueries()).toEqual([]);
      expect(fallbackCounts.reserve).toBeGreaterThan(0);
      expect(fallbackCounts.restart).toBeGreaterThan(0);
      expect(fallbackCounts["inner-reserve"]).toBeGreaterThan(0);
      expect(fallbackCounts["inner-restart"]).toBeGreaterThan(0);
    } finally {
      (QueryRuntime.prototype as { reserve: typeof origReserve }).reserve = origReserve;
      QueryRuntime.onReservationFallback = null;
      Governor.observeHoldings = null;
      await db.close();
    }
  }, 180_000);

  it("keeps the exact original snapshot when concurrent inserts, deletes, or compactions race with fallback", async () => {
    reach.beginHistory();
    const core = new StorageCore(undefined);
    await core.open();
    const origReserve = Object.getOwnPropertyDescriptor(QueryRuntime.prototype, "reserve")
      ?.value as typeof QueryRuntime.prototype.reserve;
    let mode: "" | "Rlater" | "Slater" = "";
    let sideEffect: (() => Promise<unknown>) | null = null;
    (QueryRuntime.prototype as { reserve: typeof origReserve }).reserve = function (
      this: QueryRuntime,
      ...args: Parameters<typeof origReserve>
    ) {
      if (mode === "" || this.reservationFallback === null) return origReserve.apply(this, args);
      const err =
        mode === "Rlater"
          ? new MemoryAdmissionError("query#0/injected", 1e9, 5)
          : new PreparationWouldWait("query#0/injected", 1e12, true, 1, [
              { label: "x", minimumBytes: 1e12, spillable: false },
            ]);
      const runSide = sideEffect;
      sideEffect = null;
      return (runSide ? runSide() : Promise.resolve()).then(() => {
        throw err;
      });
    };

    try {
      await core.execute(
        `CREATE TABLE t (id INT PRIMARY KEY, k INT, ${COLS.map((c) => `${c} TEXT`).join(", ")})`,
      );
      const ins = (a: number, b: number, kExpr = "x * 7919 % 10007") =>
        core.execute(
          `INSERT INTO t SELECT x, ${kExpr}, ${COLS.map(() => "'a' || x").join(", ")} FROM generate_series(${String(a)}, ${String(b)}) s(x)`,
        );
      await ins(1, 3000);

      const idsOf = (res: Awaited<ReturnType<StorageCore["execute"]>>): number[] => {
        if (!("batches" in res)) throw new Error("expected SELECT batches");
        const out: number[] = [];
        for (const batch of res.batches) {
          const col = batch.columns[0];
          if (col?.form !== "flat" || col.data.layout !== "i32") throw new Error("expected i32 id");
          if (batch.selection !== null) {
            for (let i = 0; i < batch.selection.count; i++) {
              const row = batch.selection.rows[i] ?? 0;
              out.push(col.data.values[row] ?? 0);
            }
          } else {
            for (let i = 0; i < batch.length; i++) out.push(col.data.values[i] ?? 0);
          }
        }
        return out;
      };

      let nextId = 9000;
      for (const m of ["Rlater", "Slater"] as const) {
        for (const what of ["insert", "delete", "compact"] as const) {
          mode = "";
          const want = idsOf(await core.execute(`${BASE_TOP_N} 6`));
          let raced = false;
          sideEffect = async () => {
            mode = "";
            if (what === "insert") {
              const id = nextId++;
              await ins(id, id, String(-id));
            } else {
              await core.execute(`DELETE FROM t WHERE id = ${String(want[2])}`);
            }
            if (what === "compact") {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            raced = true;
            mode = m;
          };
          mode = m;
          const during = idsOf(await core.execute(`${BASE_TOP_N} 6`));
          mode = "";
          const after = idsOf(await core.execute(`${BASE_TOP_N} 6`));
          expect(raced, `${m}/${what} side effect ran`).toBe(true);
          expect(during, `${m}/${what} must preserve old snapshot`).toEqual(want);
          expect(after, `${m}/${what} next query must see mutation`).not.toEqual(want);
          if (what === "insert") reach.reach("snapshot-insert");
          if (what === "delete") reach.reach("snapshot-delete");
          if (what === "compact") reach.reach("snapshot-compact");
        }
      }
    } finally {
      (QueryRuntime.prototype as { reserve: typeof origReserve }).reserve = origReserve;
      await core.close();
    }
  }, 60_000);

  it("closes held preparation credit in resetForFallback before a smaller fallback plan prepares", async () => {
    const governor = new Governor(16 * MiB);
    const prep = new PreparationGovernor(governor, "query#1/prep", () => false);
    const wait = new PreparationWouldWait("query#1/prep", 4 * MiB, false, 0, [
      { label: "a", minimumBytes: 4 * MiB, spillable: false },
    ]);
    await prep.regrow(wait, new AbortController().signal, () => ({ grants: [] }));
    expect(governor.usedBytes).toBeGreaterThanOrEqual(4 * MiB);
    prep.resetForFallback();
    expect(governor.usedBytes).toBe(0);
    prep.close();
  });
});
