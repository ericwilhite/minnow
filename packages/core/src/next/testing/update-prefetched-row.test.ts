/**
 * `TableWriter.update` with a prefetched old row (access/modify.ts `PrefetchedRow`): ON CONFLICT
 * DO UPDATE passes the conflicting row it already read, and the update uses it instead of reading
 * the row again.
 *
 * Law (the contract comment on `PrefetchedRow`): the prefetched values are used only when the batch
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
import { expect, it } from "vitest";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { Snapshot } from "../access/snapshot.js";
import { createReach, UPDATE_PREFETCHED_ROW_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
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

/** The locator of each of `ids` in `view` (through the primary key). */
async function locate(view: Snapshot, t: number, ids: readonly number[]): Promise<number[]> {
  const keys = new KeyBatch(FREE);
  if (
    !encodeKeyBatch(
      "equality",
      [{ vector: ints(ids), direction: "asc", nulls: "first" }],
      { length: ids.length, selection: null },
      keys,
    ).done
  )
    throw new Error("A key batch was not encoded whole");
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
        locator: variant === "other locator" ? need(second) : need(first),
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
    const reach = createReach("update prefetched row", UPDATE_PREFETCHED_ROW_REACH);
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
      reach.assertReached();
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
