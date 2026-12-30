/**
 * Generated multi-group boundary histories for Top-N scan pushdown against PGlite.
 *
 * Law: values sitting right on the Top-N threshold across groups, pages, added columns, deletions,
 * and held snapshots under concurrent writes must return PostgreSQL's exact rows and order for
 * every combination of direction, NULLS FIRST/LAST, special floats (NaN, +/-Infinity, -0), exact
 * 64-bit BIGINT past 2^53, long UTF-8 text (including U+10FFFF), DATE, TIMESTAMPTZ, BOOLEAN, and
 * REAL.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, TOPN_SCAN_BOUNDARIES_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { TableScan } from "../exec/table-scan.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MAX_CODEPOINT = "U&'\\+10FFFF'";

const FAMILIES: ReadonlyArray<readonly [string, readonly string[]]> = [
  [
    "DOUBLE PRECISION",
    [
      "'NaN'::float8",
      "'Infinity'::float8",
      "5::float8",
      "'-0'::float8",
      "0::float8",
      "'-Infinity'::float8",
    ],
  ],
  [
    "BIGINT",
    [
      "9007199254740991",
      "9007199254740992",
      "9007199254740993",
      "-9007199254740993",
      "4611686018427387905",
      "7",
    ],
  ],
  ["INT", ["1", "2", "3", "4"]],
  ["TEXT", ["''", "'a'", "'b'", "'aa'"]],
  [
    "TEXT",
    [
      "repeat('p', 90) || 'a'",
      "repeat('p', 90) || 'b'",
      "repeat('p', 90)",
      `repeat(${MAX_CODEPOINT}, 30)`,
      `repeat(${MAX_CODEPOINT}, 29)`,
    ],
  ],
  ["DATE", ["DATE '2024-01-01'", "DATE '2024-01-02'", "DATE '1999-01-01'"]],
  [
    "TIMESTAMPTZ",
    [
      "TIMESTAMPTZ '2024-01-01 00:00:00.000001+00'",
      "TIMESTAMPTZ '2024-01-01 00:00:00.000002+00'",
      "TIMESTAMPTZ '2024-01-01 00:00:00+00'",
    ],
  ],
  ["BOOLEAN", ["true", "false"]],
  ["REAL", ["'NaN'::real", "0.1::real", "0.2::real"]],
];

const reach = createReach("next-topn-scan-boundaries", TOPN_SCAN_BOUNDARIES_REACH);

let pg: PGlite;

beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET TIME ZONE 'UTC'");
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

describe("Top-N scan boundary histories vs PGlite", () => {
  const seeds = seedsFor("next-topn-scan-boundaries", [0x7b01, 0x7b02]);
  for (const seed of seeds) {
    it(`matches PGlite on threshold-boundary groups, snapshots, and added columns (seed ${String(seed)})`, async () => {
      const rand = mulberry32(seed);
      const int = (a: number, b: number) => a + Math.floor(rand() * (b - a + 1));
      const pick = <T>(items: readonly T[]): T => {
        const chosen = items[int(0, items.length - 1)];
        if (chosen === undefined) throw new RangeError("empty array");
        return chosen;
      };
      const chance = (p: number) => rand() < p;

      const pruned = { groups: 0, pages: 0 };
      const origClose = Object.getOwnPropertyDescriptor(TableScan.prototype, "close")
        ?.value as typeof TableScan.prototype.close;
      TableScan.prototype.close = function (this: TableScan) {
        pruned.groups += this.stats.groupsPruned;
        pruned.pages += this.stats.pagesPruned;
        return origClose.call(this);
      };

      try {
        // Two histories per seed: normal rows and fat rows so both paths are always exercised.
        for (const fat of [false, true]) {
          reach.beginHistory();
          if (fat) reach.reach("fat-rows");

          const core = await new StorageCore(8192).open();
          try {
            await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
            const textFam = FAMILIES[fat ? 4 : 3];
            const floatFam = FAMILIES[0];
            const bigintFam = FAMILIES[1];
            if (textFam === undefined || floatFam === undefined || bigintFam === undefined) {
              throw new RangeError("missing family definition");
            }
            const fams: Array<readonly [string, readonly string[]]> = [
              textFam, // short or long UTF-8 TEXT
              floatFam, // DOUBLE PRECISION with NaN / +/-Infinity / -0
              bigintFam, // BIGINT past 2^53
              pick(FAMILIES.slice(2)),
            ];
            reach.reach("float8-specials");
            reach.reach("bigint-over-53bit");
            if (fat) reach.reach("long-text-utf8");

            const ddlCore = `CREATE TABLE t (id INT PRIMARY KEY, ${fams
              .map((f, i) => `k${String(i)} ${f[0]}`)
              .join(", ")}, p TEXT)`;
            const ddlPg = `CREATE TABLE t (id INT PRIMARY KEY, ${fams
              .map((f, i) => `k${String(i)} ${f[0] === "TEXT" ? 'TEXT COLLATE "C"' : f[0]}`)
              .join(", ")}, p TEXT)`;
            await core.execute(ddlCore);
            await pg.exec(ddlPg);

            const both = async (sql: string) => {
              await core.execute(sql);
              await pg.exec(sql);
            };

            let hi = 0;
            let addedKz = false;
            const flush = async () => {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            };

            const insertChunk = async (count: number, only?: string, small = false) => {
              const exprs = fams.map((fam) => {
                if (only !== undefined) return only;
                const a = pick(fam[1]);
                const b = pick(fam[1]);
                const mode = int(0, 7);
                if (mode === 0) return "NULL";
                if (mode === 1) return `CASE WHEN x % 97 = 5 THEN NULL ELSE ${a} END`;
                if (mode === 2) return `CASE WHEN x % 97 = 5 THEN ${a} END`;
                if (mode < 5) return a;
                if (mode === 5) return `CASE WHEN x % 211 = 5 THEN ${a} ELSE ${b} END`;
                if (mode === 6) return `CASE WHEN x % 2 = 0 THEN ${a} ELSE ${b} END`;
                return `CASE x % 5 WHEN 0 THEN ${a} WHEN 1 THEN NULL ELSE ${b} END`;
              });
              for (let lo = hi + 1; lo <= hi + count; lo += 1000) {
                const end = Math.min(lo + 999, hi + count);
                const payload =
                  fat && !small ? "repeat('f', 1400) || x::text" : "'p' || (x % 9)::text";
                const kzCol = addedKz ? ", kz" : "";
                const kzVal = addedKz ? `, ${pick(["NULL", "1", "x % 3"])}::int` : "";
                await both(
                  `INSERT INTO t (id, ${fams
                    .map((_, i) => `k${String(i)}`)
                    .join(
                      ", ",
                    )}, p${kzCol}) SELECT x, ${exprs.join(", ")}, ${payload}${kzVal} FROM generate_series(${String(lo)}, ${String(end)}) s(x)`,
                );
              }
              hi += count;
            };

            const checkQueries = async (
              tag: string,
              held?: { pin: ReturnType<typeof core.harness.path.pin> },
              savedOrders?: Map<string, number[]>,
            ) => {
              const names = [
                ...fams.map((_, i) => `k${String(i)}`),
                ...(addedKz && !held ? ["kz"] : []),
              ];
              for (const keyCol of names) {
                for (const dir of ["ASC", "DESC"] as const) {
                  for (const nul of ["FIRST", "LAST"] as const) {
                    const idDir = held ? "ASC" : pick(["ASC", "DESC"] as const);
                    const ob = `${keyCol} ${dir} NULLS ${nul}, id ${idDir}`;
                    const order =
                      savedOrders?.get(ob) ??
                      (
                        await pg.query<number[]>(`SELECT id FROM t ORDER BY ${ob}`, [], {
                          rowMode: "array",
                        })
                      ).rows.map((r) => Number(r[0]));
                    for (const lim of [pick([1, 3]), pick([10, 40]), pick([130, 300])]) {
                      const cols = pick(["id", "id, p", "id, k0, k1, p"]);
                      const sql = `SELECT ${cols} FROM t ORDER BY ${ob} LIMIT ${String(lim)}`;
                      pruned.groups = 0;
                      pruned.pages = 0;
                      const res =
                        held === undefined
                          ? await core.execute(sql)
                          : await core.read(core.prepare(sql), [], undefined, undefined, held.pin);
                      if (!("batches" in res)) throw new Error(`expected rows for ${sql}`);
                      const got = oracleRows(res).map((r) => Number(r.id));
                      const want = order.slice(0, lim);
                      expect(got, `${tag}: ${sql}`).toEqual(want);
                      if (pruned.groups > 0) reach.reach("group-pruned");
                      if (pruned.pages > 0) reach.reach("page-pruned");
                      if (held !== undefined && pruned.groups + pruned.pages > 0)
                        reach.reach("snapshot-pruned");
                    }
                  }
                }
              }
            };

            const groupCount = 7;
            for (let g = 0; g < groupCount; g++) {
              await insertChunk(
                g === 1 || g === 2 ? 2500 : fat ? pick([250, 1100]) : pick([200, 500, 1800]),
              );
              if (g === 3) {
                addedKz = true;
                await both("ALTER TABLE t ADD COLUMN kz INT");
                reach.reach("added-column");
              }
              if (g === 5) {
                // Hold a snapshot over rows in memory; insert more rows and flush before querying.
                await flush();
                await insertChunk(60, undefined, true);
                const saved = new Map<string, number[]>();
                for (let i = 0; i < fams.length; i++) {
                  for (const dir of ["ASC", "DESC"] as const) {
                    for (const nul of ["FIRST", "LAST"] as const) {
                      const ob = `k${String(i)} ${dir} NULLS ${nul}, id ASC`;
                      saved.set(
                        ob,
                        (
                          await pg.query<number[]>(`SELECT id FROM t ORDER BY ${ob}`, [], {
                            rowMode: "array",
                          })
                        ).rows.map((r) => Number(r[0])),
                      );
                    }
                  }
                }
                const pin = core.harness.path.pin();
                try {
                  await insertChunk(200, "NULL", true);
                  await flush();
                  await checkQueries("snapshot", { pin }, saved);
                } finally {
                  pin.release();
                }
              } else if (g !== 1 && (chance(0.85) || g === 0 || g === 2)) {
                // Skipping flush at g === 1 puts g=1 and g=2 into one multi-page durable group.
                await flush();
              }
              if (g === 4 || chance(0.3)) {
                await both(
                  `DELETE FROM t WHERE id % ${String(pick([3, 50]))} = 1 AND id > ${String(Math.max(0, hi - 400))}`,
                );
                reach.reach("deletions");
              }
            }
            await checkQueries("end");
          } finally {
            await core.close();
          }
        }
      } finally {
        TableScan.prototype.close = origClose;
      }
    }, 180_000);
  }
});
