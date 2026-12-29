/**
 * `TableWriter.update` with a prefetched old row (access/modify.ts `PrefetchedRows`): ON CONFLICT
 * DO UPDATE passes the conflicting row it already read, and the update uses it instead of reading
 * the row again.
 *
 * Law (the contract comment on `PrefetchedRows`): the prefetched values are used only when the batch
 * targets exactly their locator and they are the table's columns in catalog order; otherwise the
 * update reads the row itself, so a stale or foreign prefetch never reaches the table. When the
 * table has a key other tables reference, the update keeps its own copy: parent-key checks hold
 * the new row's vectors until the statement ends, while the caller reuses its buffers.
 *
 * The generated case moves referenced keys with ON CONFLICT DO UPDATE. next/ stores an omitted
 * ON UPDATE as `follow` (next/README.md "FK action provenance": the children follow the new key,
 * Minnow's documented extension), so PostgreSQL's reference declares ON UPDATE CASCADE, as the
 * follow campaign's does. Each key moves to a fresh value or onto a row the statement does not
 * move: no swaps (where follow and CASCADE differ), and no collision PostgreSQL's per-row unique
 * check would see before next/'s statement-end one.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { Snapshot } from "../access/snapshot.js";
import { createReach, UPDATE_PREFETCHED_ROW_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { need } from "../write/bytes.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  tableInput,
} from "../write/test-support.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const FREE = { allocate: () => true, free: () => undefined };
const reach = createReach("update prefetched row", UPDATE_PREFETCHED_ROW_REACH);
afterAll(() => {
  reach.assertReached();
});

/** The locator of each of `ids` in `view` (through the primary key). */
async function locate(view: Snapshot, t: number, ids: readonly number[]): Promise<number[]> {
  const keys = new KeyBatch(FREE);
  encodeKeyBatch(
    "equality",
    [{ vector: ints(ids), direction: "asc", nulls: "first" }],
    { length: ids.length, selection: null },
    keys,
  );
  const out = {
    probes: new Int32Array(ids.length + 1),
    locators: new Float64Array(ids.length + 1),
    count: 0,
  };
  await view.index(t, need(view.catalog.table(t)?.primaryKey)).probe(keys, out);
  keys.close();
  expect(out.count).toBe(ids.length);
  return Array.from(out.locators.subarray(0, out.count));
}

it("uses a prefetched row only at its own locator and with the table's columns", async () => {
  for (const variant of ["matching", "other locator", "other columns"] as const) {
    const h = new Harness("strict", "memory");
    const path = await h.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT), column("w", INT)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints([1, 2]), ints([10, 20]), ints([100, 200])), null),
    );
    const def = need(path.catalog.table(t));
    const [v, w] = [need(def.columns[1]).id, need(def.columns[2]).id];
    await autocommit(path, async (s) => {
      const [first, second] = await locate(s.view, t, [1, 2]);
      // Row 1's real values, or values the update must never take.
      const values =
        variant === "matching"
          ? [ints([1]), ints([10]), ints([100])]
          : [ints([9]), ints([99]), ints([999])];
      const prefetched = {
        locators: [variant === "other locator" ? need(second) : need(first)],
        columnIds:
          variant === "other columns"
            ? [def.columns[0]?.id ?? 0, w, v]
            : def.columns.map((c) => c.id),
        values,
      };
      await s
        .table(t, { assigned: [v] })
        .update(batch(locators([need(first)], t), ints([11])), null, prefetched);
    });
    const view = path.pin();
    try {
      // Row 1 keeps its own id and w; only v is assigned.
      expect(
        (await rowsOf(view, t))
          .map((row) => row.map(Number))
          .sort((a, b) => (a[0] ?? 0) - (b[0] ?? 0)),
        variant,
      ).toEqual([
        [1, 11, 100],
        [2, 20, 200],
      ]);
    } finally {
      view.release();
    }
    await h.close();
  }
});

it.each(seedsFor("next-update-prefetched-row", [0x9f01, 0x9f02]))(
  "keeps PostgreSQL's outcome when an upsert rewrites a referenced key (seed %i)",
  async (seed) => {
    const pg = new PGlite();
    await pg.waitReady;
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 2, max: 12 }),
          fc.array(fc.tuple(fc.nat(), fc.integer({ min: 0, max: 30 })), {
            minLength: 1,
            maxLength: 6,
          }),
          fc.boolean(),
          async (rows, proposals, referenced) => {
            reach.beginHistory();
            const core = await new StorageCore(8).open();
            try {
              const both = async (sql: string) => {
                await core.execute(sql);
                await pg.exec(sql);
              };
              await pg.exec("DROP TABLE IF EXISTS c; DROP TABLE IF EXISTS p");
              await both("CREATE TABLE p (id INTEGER PRIMARY KEY, code INTEGER UNIQUE, w INTEGER)");
              const child = referenced
                ? "CREATE TABLE c (id INTEGER PRIMARY KEY, code INTEGER REFERENCES p (code))"
                : "CREATE TABLE c (id INTEGER PRIMARY KEY, code INTEGER)";
              await core.execute(child);
              await pg.exec(
                referenced
                  ? "CREATE TABLE c (id INTEGER PRIMARY KEY, code INTEGER REFERENCES p (code) ON UPDATE CASCADE)"
                  : child,
              );
              reach.reach(referenced ? "referenced key" : "unreferenced key");
              await both(
                `INSERT INTO p VALUES ${Array.from({ length: rows }, (_, k) => `(${String(k + 1)}, ${String(k + 1)}, ${String(100 + k)})`).join(", ")}`,
              );
              // Children of the even codes.
              const children = Array.from({ length: rows }, (_, k) => k + 1).filter(
                (k) => k % 2 === 0,
              );
              if (children.length > 0)
                await both(
                  `INSERT INTO c VALUES ${children.map((k) => `(${String(k)}, ${String(k)})`).join(", ")}`,
                );
              // Distinct conflicting ids, each moved to a fresh code or onto the code of a row the
              // statement does not move (a 23505 in both).
              const moved = new Set<number>();
              for (const [at] of proposals) moved.add(1 + (at % rows));
              const still = Array.from({ length: rows }, (_, k) => k + 1).filter(
                (id) => !moved.has(id),
              );
              const seen = new Set<number>();
              const values = proposals.flatMap(([at, code]) => {
                const id = 1 + (at % rows);
                if (seen.has(id)) return [];
                seen.add(id);
                const onto =
                  still.length > 0 && code % 5 === 0 ? still[code % still.length] : undefined;
                return [`(${String(id)}, ${String(onto ?? 1000 + id)}, 0)`];
              });
              const sql = `INSERT INTO p VALUES ${values.join(", ")} ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code`;
              const state = async (run: () => Promise<unknown>, code: (e: unknown) => unknown) => {
                try {
                  await run();
                  return null;
                } catch (error) {
                  return code(error);
                }
              };
              const actual = await state(
                () => core.execute(sql),
                (error) => (error as { sqlState?: string }).sqlState ?? String(error),
              );
              const expected = await state(
                () => pg.query(sql),
                (error) => (error as { code?: string }).code ?? String(error),
              );
              expect(actual, sql).toEqual(expected);
              reach.reach(expected === null ? "accepted" : "23505");
              // An even code has a child: it follows the moved key.
              if (referenced && expected === null && [...seen].some((id) => id % 2 === 0))
                reach.reach("children followed");
              if (values.length > 1) reach.reach("several conflicting rows");
              for (const select of [
                "SELECT id, code, w FROM p ORDER BY id",
                "SELECT id, code FROM c ORDER BY id",
              ]) {
                const table = await core.execute(select);
                if (!("batches" in table)) throw new Error("rows");
                expect(oracleRows(table), `${sql}: ${select}`).toEqual(
                  (await pg.query(select)).rows,
                );
              }
            } finally {
              await core.close();
            }
          },
        ),
        {
          seed,
          numRuns: 48,
          examples: [
            // Code 2 has a child, which follows the moved key; a move onto a kept row is 23505.
            [4, [[1, 0]], true],
            [
              4,
              [
                [0, 0],
                [1, 0],
                [2, 0],
              ],
              true,
            ],
            [
              6,
              [
                [0, 0],
                [2, 0],
                [4, 0],
              ],
              false,
            ],
          ],
        },
      );
    } finally {
      await pg.close();
    }
  },
  180_000,
);

it.each(seedsFor("next-update-referenced-key-copy", [0x9f11, 0x9f12]))(
  "copies computed assigned vectors across chunks and batches when a referenced key changes in bulk upsert or MERGE (seed %i)",
  async (seed) => {
    const pg = new PGlite();
    await pg.waitReady;
    const random = mulberry32(seed);
    const int = (low: number, high: number) => low + Math.floor(random() * (high - low + 1));
    try {
      const scenarios: ReadonlyArray<{
        readonly keyKind: "int" | "date" | "text";
        readonly stmtKind: "upsert" | "merge";
        readonly generated: boolean;
        readonly multiBatch: boolean;
        readonly keepKey: boolean;
      }> = [
        { keyKind: "int", stmtKind: "merge", generated: false, multiBatch: false, keepKey: false },
        { keyKind: "text", stmtKind: "merge", generated: false, multiBatch: false, keepKey: false },
        { keyKind: "int", stmtKind: "upsert", generated: false, multiBatch: true, keepKey: false },
        { keyKind: "date", stmtKind: "upsert", generated: false, multiBatch: true, keepKey: false },
        { keyKind: "text", stmtKind: "upsert", generated: false, multiBatch: true, keepKey: false },
        { keyKind: "int", stmtKind: "upsert", generated: true, multiBatch: true, keepKey: false },
        { keyKind: "date", stmtKind: "upsert", generated: true, multiBatch: false, keepKey: false },
        { keyKind: "text", stmtKind: "upsert", generated: true, multiBatch: false, keepKey: false },
        { keyKind: "int", stmtKind: "upsert", generated: true, multiBatch: false, keepKey: true },
      ];
      for (const { keyKind, stmtKind, generated, multiBatch, keepKey } of scenarios) {
        reach.beginHistory();
        const core = await new StorageCore(32).open();
        try {
          const both = async (ours: string, theirs = ours) => {
            await core.execute(ours);
            await pg.exec(theirs);
          };
          await pg.exec("DROP TABLE IF EXISTS d; DROP TABLE IF EXISTS q");
          const genCol = generated
            ? ", g TEXT GENERATED ALWAYS AS (code || ':' || n::text) STORED"
            : "";
          await both(
            `CREATE TABLE q (id INT PRIMARY KEY, n INT UNIQUE, dt DATE UNIQUE, code TEXT UNIQUE, w INT${genCol})`,
          );
          if (keyKind === "int") {
            await both(
              "CREATE TABLE d (id INT PRIMARY KEY, r INT REFERENCES q (n))",
              "CREATE TABLE d (id INT PRIMARY KEY, r INT REFERENCES q (n) ON UPDATE CASCADE)",
            );
          } else if (keyKind === "date") {
            await both(
              "CREATE TABLE d (id INT PRIMARY KEY, rd DATE REFERENCES q (dt))",
              "CREATE TABLE d (id INT PRIMARY KEY, rd DATE REFERENCES q (dt) ON UPDATE CASCADE)",
            );
          } else {
            await both(
              "CREATE TABLE d (id INT PRIMARY KEY, rc TEXT REFERENCES q (code))",
              "CREATE TABLE d (id INT PRIMARY KEY, rc TEXT REFERENCES q (code) ON UPDATE CASCADE)",
            );
          }
          // Multi-batch cases cross BATCH_ROWS (2048) as well as the 256-row writer chunk boundary;
          // the plain INT upsert runs 6,000 rows to match the large multi-batch key-follow case.
          const total =
            multiBatch && keyKind === "int" && !generated
              ? 6_000
              : multiBatch
                ? int(2_200, 2_500)
                : int(600, 900);
          const count =
            multiBatch && keyKind === "int" && !generated
              ? 6_000
              : multiBatch
                ? int(2_100, total)
                : int(320, 480);
          await both(
            `INSERT INTO q (id, n, dt, code, w) SELECT x, x, DATE '2000-01-01' + x, 'k' || x::text, x * 2 FROM generate_series(1, ${String(total)}) AS s(x)`,
          );
          await both(
            keyKind === "int"
              ? "INSERT INTO d SELECT id, n FROM q"
              : keyKind === "date"
                ? "INSERT INTO d SELECT id, dt FROM q"
                : "INSERT INTO d SELECT id, code FROM q",
          );
          const offset = 1_000_000 + int(1, 50_000);
          const dateShift = 20_000 + int(1, 500);
          let sql: string;
          if (keepKey) {
            sql = `INSERT INTO q (id, n, dt, code, w) SELECT x, x, DATE '2000-01-01' + x, 'k' || x::text, x FROM generate_series(1, ${String(count)}) AS s(x) ON CONFLICT (id) DO UPDATE SET w = q.w + EXCLUDED.w + 7`;
          } else if (stmtKind === "merge") {
            sql =
              keyKind === "int"
                ? `MERGE INTO q USING (SELECT x AS id FROM generate_series(1, ${String(count)}) AS s(x)) s ON q.id = s.id WHEN MATCHED THEN UPDATE SET n = s.id + q.n + ${String(offset)}`
                : `MERGE INTO q USING (SELECT x AS id FROM generate_series(1, ${String(count)}) AS s(x)) s ON q.id = s.id WHEN MATCHED THEN UPDATE SET code = 'm-' || s.id::text || '-' || q.code`;
          } else {
            sql =
              keyKind === "int"
                ? `INSERT INTO q (id, n, dt, code, w) SELECT x, x, DATE '2000-01-01' + x, 'u-' || x::text, x FROM generate_series(1, ${String(count)}) AS s(x) ON CONFLICT (id) DO UPDATE SET n = q.n + ${String(offset)}`
                : keyKind === "date"
                  ? `INSERT INTO q (id, n, dt, code, w) SELECT x, x, DATE '2000-01-01' + x, 'u-' || x::text, x FROM generate_series(1, ${String(count)}) AS s(x) ON CONFLICT (id) DO UPDATE SET dt = q.dt + ${String(dateShift)}`
                  : `INSERT INTO q (id, n, dt, code, w) SELECT x, x, DATE '2000-01-01' + x, 'u-' || x::text, x FROM generate_series(1, ${String(count)}) AS s(x) ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code || '-' || q.code`;
          }
          await both(sql);
          const mismatchSql =
            keyKind === "int"
              ? "SELECT count(*)::int AS bad FROM q JOIN d ON d.id = q.id WHERE d.r IS DISTINCT FROM q.n"
              : keyKind === "date"
                ? "SELECT count(*)::int AS bad FROM q JOIN d ON d.id = q.id WHERE d.rd IS DISTINCT FROM q.dt"
                : "SELECT count(*)::int AS bad FROM q JOIN d ON d.id = q.id WHERE d.rc IS DISTINCT FROM q.code";
          const mismatch = await core.execute(mismatchSql);
          if (!("batches" in mismatch)) throw new Error("expected rows");
          expect(oracleRows(mismatch), `${sql}: ${mismatchSql}`).toEqual([{ bad: 0 }]);
          for (const select of [
            `SELECT id, n, dt::text AS dt, code, w${generated ? ", g" : ""} FROM q ORDER BY id`,
            keyKind === "int"
              ? "SELECT id, r FROM d ORDER BY id"
              : keyKind === "date"
                ? "SELECT id, rd::text AS rd FROM d ORDER BY id"
                : "SELECT id, rc FROM d ORDER BY id",
          ]) {
            const actual = await core.execute(select);
            if (!("batches" in actual)) throw new Error("expected rows");
            expect(oracleRows(actual), `${sql}: ${select}`).toEqual((await pg.query(select)).rows);
          }
          reach.reach("referenced key");
          reach.reach("accepted");
          reach.reach("several conflicting rows");
          if (generated) reach.reach("bulk with generated column");
          if (multiBatch) reach.reach("bulk across multiple batches");
          if (keepKey) {
            reach.reach("referenced key kept");
          } else {
            reach.reach("children followed");
            reach.reach(
              keyKind === "int"
                ? "bulk computed integer key"
                : keyKind === "date"
                  ? "bulk computed date key"
                  : "bulk computed text key",
            );
            reach.reach(stmtKind === "upsert" ? "bulk upsert" : "bulk merge");
          }
        } finally {
          await core.close();
        }
      }
    } finally {
      await pg.close();
    }
  },
  180_000,
);

it("copies the prefetched row when a referenced key keeps an unassigned column", async () => {
  // The children follow (a, b) with b from the new row's vectors, read when the statement ends:
  // after the upsert has fetched, and reused its buffers for, every later conflicting row.
  const pg = new PGlite();
  await pg.waitReady;
  const core = await new StorageCore(8).open();
  try {
    const both = async (ours: string, theirs = ours) => {
      await core.execute(ours);
      await pg.exec(theirs);
    };
    await both("CREATE TABLE p (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, UNIQUE (a, b))");
    await both(
      "CREATE TABLE c (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, FOREIGN KEY (a, b) REFERENCES p (a, b))",
      "CREATE TABLE c (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, FOREIGN KEY (a, b) REFERENCES p (a, b) ON UPDATE CASCADE)",
    );
    await both("INSERT INTO p VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)");
    await both("INSERT INTO c VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)");
    const sql =
      "INSERT INTO p VALUES (1, 101, 0), (2, 102, 0), (3, 103, 0) ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a";
    await core.execute(sql);
    await pg.query(sql);
    for (const select of [
      "SELECT id, a, b FROM p ORDER BY id",
      "SELECT id, a, b FROM c ORDER BY id",
    ]) {
      const table = await core.execute(select);
      if (!("batches" in table)) throw new Error("rows");
      expect(oracleRows(table), select).toEqual((await pg.query(select)).rows);
    }
  } finally {
    await core.close();
    await pg.close();
  }
});
