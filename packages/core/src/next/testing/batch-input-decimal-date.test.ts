/**
 * Seeded PGlite differential tests for `BatchInput` ASCII `NUMERIC(p, s)` / `DATE` direct parsing
 * (`exec/batch-input.ts`) and `ColumnChunk.append` uniform-decimal + word-aligned validity fast
 * paths (`write/columns.ts`).
 *
 * Law: PostgreSQL `NUMERIC(p, s)` exact scale, half-away-from-zero rounding, precision overflow
 * (`22003`), syntax (`22P02`), `DATE` calendar/leap-year validity (`22007`/`22008`), and exact
 * NULL preservation across memtable and compacted storage.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import * as numericMod from "../numeric.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import * as temporalMod from "../temporal.js";

const reach = createReach("next-batch-input-decimal-date", [
  "ascii-decimal-fast",
  "ascii-date-fast",
  "numeric-f64-fast",
  "numeric-rounding-fallback",
  "numeric-overflow-22003",
  "numeric-syntax-22P02",
  "date-leap-and-invalid",
  "nullable-varlen-and-decimal-memtable",
]);

let pg: PGlite;

beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

describe("BatchInput direct NUMERIC(p, s) and DATE parsing + ColumnChunk bulk append", () => {
  it("bypasses numericInput and parseDate for plain ASCII NUMERIC(19,4) and YYYY-MM-DD batches", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute(
        `CREATE TABLE ledger (
          id TEXT PRIMARY KEY,
          day DATE,
          amt NUMERIC(19, 4),
          num_f NUMERIC(10, 2),
          note TEXT
        )`,
      );
      const rows = Array.from({ length: 1_500 }, (_, i) => ({
        id: `r_${String(i).padStart(5, "0")}`,
        day:
          i % 5 === 0
            ? null
            : `2024-${String((i % 12) + 1).padStart(2, "0")}-${String((i % 28) + 1).padStart(2, "0")}`,
        amt:
          i % 4 === 0
            ? null
            : i % 7 === 0
              ? "-0.00"
              : `${i % 2 === 0 ? "" : "-"}${String(i * 13)}.${String((i * 17) % 10000).padStart(4, "0")}`,
        num_f: i % 3 === 0 ? null : ((i * 29 - 5000) % 100000) / 100,
        note: i % 3 === 0 ? null : `note_${String(i % 200)}`,
      }));

      const numSpy = vi.spyOn(numericMod, "numericInput");
      const dateSpy = vi.spyOn(temporalMod, "parseDate");
      try {
        await db.insert("ledger", rows);
        expect(
          numSpy,
          "plain ASCII/f64 NUMERIC(p,s) must skip numericInput",
        ).not.toHaveBeenCalled();
        expect(dateSpy, "plain YYYY-MM-DD DATE must skip parseDate").not.toHaveBeenCalled();
        reach.beginHistory();
        reach.reach("ascii-decimal-fast");
        reach.reach("ascii-date-fast");
        reach.reach("numeric-f64-fast");
        reach.reach("nullable-varlen-and-decimal-memtable");
      } finally {
        numSpy.mockRestore();
        dateSpy.mockRestore();
      }

      // Verify values both in memtable and after compaction.
      const before = (
        await db.query(
          "SELECT id, day::text AS day, amt::text AS amt, num_f::text AS num_f, note FROM ledger WHERE id IN ('r_00000', 'r_00001', 'r_00007', 'r_01499') ORDER BY id",
        )
      ).rows();
      await db.compact();
      const after = (
        await db.query(
          "SELECT id, day::text AS day, amt::text AS amt, num_f::text AS num_f, note FROM ledger WHERE id IN ('r_00000', 'r_00001', 'r_00007', 'r_01499') ORDER BY id",
        )
      ).rows();
      expect(after).toEqual(before);
      expect(before).toEqual([
        { id: "r_00000", day: null, amt: null, num_f: null, note: null },
        { id: "r_00001", day: "2024-02-02", amt: "-13.0017", num_f: "-49.71", note: "note_1" },
        { id: "r_00007", day: "2024-08-08", amt: "0.0000", num_f: "-47.97", note: "note_7" },
        { id: "r_01499", day: "2024-12-16", amt: "-19487.5483", num_f: "384.71", note: "note_99" },
      ]);
    } finally {
      await db.close();
    }
  });

  for (const seed of seedsFor("next-batch-input-decimal-date", [0x72a1, 0x72a2])) {
    it(`matches PostgreSQL across NUMERIC(p,s) edge cases, rounding, overflow, syntax, and DATE edges (seed ${String(seed)})`, async () => {
      const rand = mulberry32(seed);
      const ddl = `CREATE TABLE dec_edge (
        id INTEGER PRIMARY KEY,
        n52 NUMERIC(5, 2),
        n194 NUMERIC(19, 4),
        d DATE
      )`;
      await pg.exec(`DROP TABLE IF EXISTS dec_edge; ${ddl}`);
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute(ddl);

        const goodVals = [
          "0",
          "-0",
          "+0.0",
          ".5",
          "-.5",
          "5.",
          "000000000000000001.25",
          "999.99",
          "-999.99",
          "12.345", // rounds half away from zero to 12.35
          "-12.345", // rounds to -12.35
          "1.005",
          "1e2",
        ];
        const goodDates = [
          "2024-02-29", // leap year
          "2000-02-29", // century leap year
          "1999-12-31",
          "0001-01-01",
          "9999-12-31",
          " 2024-03-15 ",
          "infinity",
          "-infinity",
        ];
        const rows = Array.from({ length: 80 }, (_, i) => {
          const v: string | null =
            i < goodVals.length
              ? (goodVals[i] ?? null)
              : i % 5 === 0
                ? null
                : `${rand() < 0.5 ? "-" : ""}${String(Math.floor(rand() * 999))}.${String(Math.floor(rand() * 1000)).padStart(3, "0")}`;
          const bigV: string | null =
            i === 0 ? "999999999999999.9999" : i === 1 ? "-999999999999999.9999" : v;
          const dt: string | null =
            i < goodDates.length
              ? (goodDates[i] ?? null)
              : i % 4 === 0
                ? null
                : `202${String(Math.floor(rand() * 6))}-${String(Math.floor(rand() * 12) + 1).padStart(2, "0")}-${String(Math.floor(rand() * 28) + 1).padStart(2, "0")}`;
          return { id: i + 1, n52: v, n194: bigV, d: dt };
        });

        await db.insert("dec_edge", rows);
        const sqlVals = rows
          .map(
            (r) =>
              `(${String(r.id)},${r.n52 === null ? "NULL" : `'${r.n52}'`},${
                r.n194 === null ? "NULL" : `'${r.n194}'`
              },${r.d === null ? "NULL" : `'${r.d}'`})`,
          )
          .join(",");
        await pg.exec(`INSERT INTO dec_edge VALUES ${sqlVals}`);

        const got = (
          await db.query(
            "SELECT id, n52::text AS n52, n194::text AS n194, d::text AS d FROM dec_edge ORDER BY id",
          )
        ).rows();
        const want = (
          await pg.query<{ id: number; n52: string | null; n194: string | null; d: string | null }>(
            "SELECT id, n52::text AS n52, n194::text AS n194, d::text AS d FROM dec_edge ORDER BY id",
          )
        ).rows;
        expect(got).toEqual(want);
        reach.beginHistory();
        reach.reach("numeric-rounding-fallback");

        // Error cases must match PostgreSQL SQLSTATEs.
        const errCases: ReadonlyArray<{
          readonly row: { id: number; n52: string | null; n194: string | null; d: string | null };
          readonly code: string;
          readonly mark:
            "numeric-overflow-22003" | "numeric-syntax-22P02" | "date-leap-and-invalid";
        }> = [
          {
            row: { id: 901, n52: "1000.00", n194: "1", d: "2024-01-01" },
            code: "22003",
            mark: "numeric-overflow-22003",
          },
          {
            row: { id: 902, n52: "999.999", n194: "1", d: "2024-01-01" },
            code: "22003",
            mark: "numeric-overflow-22003",
          },
          {
            row: { id: 903, n52: ".", n194: "1", d: "2024-01-01" },
            code: "22P02",
            mark: "numeric-syntax-22P02",
          },
          {
            row: { id: 904, n52: "-", n194: "1", d: "2024-01-01" },
            code: "22P02",
            mark: "numeric-syntax-22P02",
          },
          {
            row: { id: 905, n52: "1.2.3", n194: "1", d: "2024-01-01" },
            code: "22P02",
            mark: "numeric-syntax-22P02",
          },
          {
            row: { id: 906, n52: "1", n194: "1", d: "2023-02-29" },
            code: "22008",
            mark: "date-leap-and-invalid",
          },
          {
            row: { id: 907, n52: "1", n194: "1", d: "2100-02-29" },
            code: "22008",
            mark: "date-leap-and-invalid",
          },
          {
            row: { id: 908, n52: "1", n194: "1", d: "2024-13-01" },
            code: "22008",
            mark: "date-leap-and-invalid",
          },
          {
            row: { id: 909, n52: "1", n194: "1", d: "not-a-date" },
            code: "22007",
            mark: "date-leap-and-invalid",
          },
        ];
        for (const { row, code, mark } of errCases) {
          const gotCode = await db.insert("dec_edge", [row]).then(
            () => "ok",
            (e: unknown) => (e as { sqlState?: string }).sqlState ?? "ERR",
          );
          const wantCode = await pg
            .exec(
              `INSERT INTO dec_edge VALUES (${String(row.id)},'${row.n52 ?? ""}','${row.n194 ?? ""}','${row.d ?? ""}')`,
            )
            .then(
              () => "ok",
              (e: unknown) => (e as { code?: string }).code ?? "ERR",
            );
          expect(gotCode, JSON.stringify(row)).toBe(code);
          expect(gotCode, JSON.stringify(row)).toBe(wantCode);
          reach.beginHistory();
          reach.reach(mark);
        }
      } finally {
        await db.close();
      }
    }, 60_000);
  }
});
