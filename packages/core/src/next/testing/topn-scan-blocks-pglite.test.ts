/**
 * Exhaustive 3-block threshold ordering tests for Top-N scan pushdown against PGlite.
 *
 * Law: for every ordering of three 4,096-row blocks carrying boundary values (NULL, NaN, -0, 0,
 * +/-Infinity, BIGINT past 2^53, empty/short TEXT, DATE, BOOLEAN), whatever threshold the first
 * block establishes, every later block must be kept or pruned identically to PostgreSQL for both
 * LIMIT and OFFSET crossing a block boundary.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, TOPN_SCAN_BLOCKS_REACH } from "../../testing/reach.js";
import { TableScan } from "../exec/table-scan.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const BLOCK_ROWS = 4096;

const TYPE_CASES: ReadonlyArray<
  readonly [
    "DOUBLE PRECISION" | "REAL" | "TEXT" | "BIGINT" | "DATE" | "BOOLEAN",
    readonly [string, string, string, string],
  ]
> = [
  ["DOUBLE PRECISION", ["NULL", "'NaN'::float8", "-1::float8", "'Infinity'::float8"]],
  ["REAL", ["NULL", "'NaN'::real", "'-0'::real", "0::real"]],
  ["TEXT", ["NULL", "''", "'a'", "'b'"]],
  ["BIGINT", ["NULL", "9007199254740993", "9007199254740992", "-1"]],
  ["DATE", ["NULL", "DATE '2024-01-01'", "DATE '1960-01-01'", "DATE '2024-01-02'"]],
  ["BOOLEAN", ["NULL", "true", "false", "true"]],
];

const reach = createReach("next-topn-scan-blocks", TOPN_SCAN_BLOCKS_REACH);

let pg: PGlite;

beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

describe("Top-N scan 3-block threshold orderings vs PGlite", () => {
  const triples: Array<readonly [number, number, number]> = [];
  for (let a = 0; a < 4; a++)
    for (let b = 0; b < 4; b++) for (let c = 0; c < 4; c++) triples.push([a, b, c]);

  for (const [type, values] of TYPE_CASES) {
    it(`keeps and prunes every 3-block triple accurately for ${type}`, async () => {
      reach.beginHistory();
      reach.reach(type);

      // BOOLEAN packs 12,288 rows into a single page after compact(), so flush each block into its
      // own durable group to exercise group-level zone-map pruning for BOOLEAN as well.
      const separateGroups = type === "BOOLEAN";
      const blockSize = separateGroups ? 512 : BLOCK_ROWS;
      const core = separateGroups ? await new StorageCore(8192).open() : null;
      const db = separateGroups
        ? null
        : await MinnowDatabase.open({ backend: new MemoryBackend() });
      const origClose = Object.getOwnPropertyDescriptor(TableScan.prototype, "close")
        ?.value as typeof TableScan.prototype.close;
      let prunedCount = 0;
      TableScan.prototype.close = function (this: TableScan) {
        prunedCount += this.stats.groupsPruned + this.stats.pagesPruned;
        return origClose.call(this);
      };

      try {
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        const bad: string[] = [];
        for (let t = 0; t < 4; t++) {
          const slice = triples.slice(t * 16, t * 16 + 16);
          const colTypePg = type === "TEXT" ? 'TEXT COLLATE "C"' : type;
          await pg.exec(
            `CREATE TABLE t${String(t)} (id INT PRIMARY KEY, ${slice
              .map((_, i) => `c${String(i)} ${colTypePg}`)
              .join(", ")})`,
          );
          const createSql = `CREATE TABLE t${String(t)} (id INT PRIMARY KEY, ${slice
            .map((_, i) => `c${String(i)} ${type}`)
            .join(", ")})`;
          if (core !== null) await core.execute(createSql);
          else if (db !== null) await db.execute(createSql);

          for (const block of [0, 1, 2] as const) {
            const sql = `INSERT INTO t${String(t)} SELECT x, ${slice
              .map((triple) => `CAST(${values[triple[block]] ?? "NULL"} AS ${type})`)
              .join(
                ", ",
              )} FROM generate_series(${String(block * blockSize + 1)}, ${String((block + 1) * blockSize)}) s(x)`;
            await pg.exec(sql);
            if (core !== null) {
              await core.execute(sql);
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            } else if (db !== null) {
              await db.execute(sql);
            }
          }
          if (db !== null) await db.compact();

          for (let i = 0; i < 16; i++) {
            for (const dir of ["ASC", "DESC"] as const) {
              for (const nulls of ["FIRST", "LAST"] as const) {
                for (const tail of [
                  "LIMIT 3",
                  `OFFSET ${String(blockSize - 2)} LIMIT 4`,
                ] as const) {
                  const idDir = i % 2 === 1 ? "DESC" : "ASC";
                  const q = `SELECT id FROM t${String(t)} ORDER BY c${String(i)} ${dir} NULLS ${nulls}, id ${idDir} ${tail}`;
                  const want = JSON.stringify((await pg.query(q)).rows);
                  let gotRows: Array<{ id: number }>;
                  if (core !== null) {
                    const res = await core.execute(q);
                    if (!("batches" in res)) throw new Error(`expected rows for ${q}`);
                    gotRows = oracleRows(res).map((r) => ({ id: Number(r.id) }));
                  } else if (db !== null) {
                    gotRows = (await db.query(q)).rows().map((r) => ({ id: Number(r.id) }));
                  } else {
                    throw new Error("missing database handle");
                  }
                  const got = JSON.stringify(gotRows);
                  if (want !== got) {
                    const triple = slice[i];
                    bad.push(
                      `${triple ? triple.map((x) => values[x]).join(",") : ""} | ${q} | want ${want} | got ${got}`,
                    );
                  }
                  if (tail.startsWith("OFFSET")) reach.reach("offset-crossing-block");
                }
              }
            }
          }
        }
        expect(bad.slice(0, 5)).toEqual([]);
        expect(prunedCount).toBeGreaterThan(0);
        reach.reach("group-or-page-pruned");
      } finally {
        TableScan.prototype.close = origClose;
        if (core !== null) await core.close();
        if (db !== null) await db.close();
      }
    }, 160_000);
  }
});
