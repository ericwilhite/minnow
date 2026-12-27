/**
 * Sort run batching, smallest-first balanced merges, exact wide-NUMERIC merge reserves, window
 * 1-row partition batching, charged text-partition reconstruction, sliced text partition ordering,
 * and aggregate GroupValues compaction under deterministic work-count and PGlite parity checks.
 *
 * Law:
 * - PostgreSQL ORDER BY / WINDOW semantics (exact row values and order, compared with PGlite and
 *   against `sortPath: "sort"`).
 * - External sort never degrades to 1 run per row for any column type (including unconstrained
 *   NUMERIC) or memory cap from operator minimum to minimum + 8 MiB; more memory never causes
 *   an order-of-magnitude work cliff.
 * - Multi-pass merging merges smallest runs first with the widest exact fan-in pool memory allows,
 *   keeping total spilled bytes O(N log_k(runs)), collapsing narrow runs before wide 2-way merges,
 *   and reserving exact staging/output/decoded-wide-decimal headroom (or pinning one 2-way step)
 *   so no sort that can finish is refused with a second progress loan.
 * - Every refusal is SQLSTATE 53200; close and abort return governor and spill balances to 0.
 * - Multi-key/equal-prefix radix sorts, merge cursor opens, and 100k text-partition window sorts
 *   yield within bounded slices.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { createReach, SORT_RUNS_SWEEP_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor, MemoryAdmissionError, bigintBytes } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemorySpillFile, MemorySpillService } from "../spill/memory-spill.js";
import { MemoryBackend } from "../storage/memory-store.js";
import {
  ANYNUM,
  BIG,
  DBL,
  INT,
  TEXT,
  ArraySource,
  CollectSink,
  batchesOf,
  vectorOf,
  type Row,
} from "../exec/join-fixtures.js";
import { GroupValues } from "../exec/agg/values.js";
import { drive, TaskClock } from "../exec/pipeline.js";
import { HeldRow, SortOperator, sortMinimumBytes } from "../exec/sort.js";
import { PageWriter, decodePage, wideDecimalSlotBytes } from "../exec/spill-pages.js";
import { Pool } from "../exec/spill-pool.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "../exec/window.js";
import { GroupedRows } from "../exec/window-sort.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Vector } from "../vector/vector.js";
import {
  PREFIX_WORDS,
  RadixScratch,
  TUPLE_WORDS,
  mergeSortJob,
  msdSort,
  msdSort4,
  type SortColumn,
} from "../exec/sort-keys.js";
import { Slice } from "../exec/slices.js";

const reach = createReach("sort runs and merge sweep", SORT_RUNS_SWEEP_REACH);
let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const asc = (column: number): SortColumn => ({
  column,
  direction: "asc",
  nulls: "last",
  collation: null,
});

function sortGovernorCap(minimum: number, slack: number): number {
  return Math.max(minimum + slack + (1 << 20), Math.ceil(((minimum + slack) * 8) / 7));
}

/** Verifies exact row multiset (by unique id at column 0) and non-decreasing key order. */
function expectExactSortedOrder(
  rows: readonly Row[],
  expectedCount: number,
  keyAt: (row: Row) => string | bigint | number,
): void {
  expect(rows).toHaveLength(expectedCount);
  const seen = new Uint8Array(expectedCount);
  let prevKey: string | bigint | number | null = null;
  let prevId = -1;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    if (row === undefined) throw new Error(`Missing row ${String(i)}`);
    const id = Number(row[0]);
    expect(id).toBeGreaterThanOrEqual(0);
    expect(id).toBeLessThan(expectedCount);
    expect(seen[id], `duplicate id ${String(id)}`).toBe(0);
    seen[id] = 1;
    const key = keyAt(row);
    if (prevKey !== null) {
      const cmp = key < prevKey ? -1 : key > prevKey ? 1 : id - prevId;
      expect(cmp, `out of order at index ${String(i)}`).toBeGreaterThanOrEqual(0);
    }
    prevKey = key;
    prevId = id;
  }
}

describe("sort run batching, exact reserves, and balanced merges across cap sweeps", () => {
  it.each(seedsFor("sort-runs-cap-sweep", [1041, 2083]))(
    "window fallback and standalone sorts sweep minimum..minimum+8MiB without a run cliff (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const small = 1_100;
      const tail = 5_000;
      const types: readonly PhysicalType[] = [
        INT,
        INT,
        INT,
        ANYNUM,
        ...Array.from({ length: 6 }, () => TEXT),
      ];
      const spec: WindowSpec = {
        types,
        partitionBy: [0],
        orderBy: [asc(1)],
        functions: [
          { fn: "lag", arg: 1, amount: { column: 2 }, frame: null, type: INT },
          {
            fn: "sum",
            arg: 3,
            frame: {
              unit: "rows",
              start: { kind: "preceding", offset: 3 },
              end: { kind: "current-row", offset: null },
              exclude: "no-others",
            },
            type: ANYNUM,
          },
        ],
      };
      const pad = "abcdefgh".repeat(24);
      const rows: Row[] = [];
      for (let i = 0; i < small + tail; i++) {
        const key = i < small ? i : 1_000_000;
        const ord = ((i * 7919 + seed) % (small + tail)) * 2 + (i < small ? 0 : 1);
        const amt = i % 3;
        const num = BigInt((i * 37) % 100_000);
        rows.push([
          key,
          ord,
          amt,
          num,
          ...Array.from({ length: 6 }, (_, c) => (i < small ? pad + String(c) : "z")),
        ]);
      }

      const minimum = windowMinimumBytes(types, 2);
      const slacksK = [0, 256, 512, 768, 1024, 1280, 1536, 2048, 4096, 8192];
      let baselineRows: Row[] | null = null;
      const workByCap: Array<{ slackK: number; runs: number; spilled: number; passes: number }> =
        [];

      for (const slackK of slacksK) {
        const slack = slackK * 1024;
        const governor = new Governor(sortGovernorCap(minimum, slack));
        const grant = await governor.admit({
          label: "window-sweep",
          minimumBytes: minimum,
          spillable: true,
        });
        const spill = new MemorySpillService();
        const sink = new CollectSink();
        const op = new WindowOperator(spec, { grant, spill, queryId: 10 + slackK }, sink);
        try {
          await drive(new ArraySource(batchesOf(types, rows, { batchRows: 512 })), op);
          await op.closed;
          expect(sink.rows).toHaveLength(rows.length);
          const sort = op.profile.sort;
          const runs = sort.runs;
          const spilled = sort.spilledBytes;
          const passes = sort.mergePasses;
          workByCap.push({ slackK, runs, spilled, passes });
          expect(runs, `slack ${String(slackK)}K runs`).toBeLessThanOrEqual(48);
          expect(passes, `slack ${String(slackK)}K passes`).toBeLessThanOrEqual(4);
          expect(spilled, `slack ${String(slackK)}K spilledBytes`).toBeLessThan(8 << 20);
          if (runs > 0) reach.reach("window fallback batched across cap sweep");

          const normalized = sink.rows.map((r) => [
            Number(r[0]),
            Number(r[1]),
            r[10] === null ? null : Number(r[10]),
            String(r[11]),
          ]);
          if (baselineRows === null) baselineRows = normalized;
          else expect(normalized).toEqual(baselineRows);
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(governor.loanedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }

      const tightSpill = Math.max(1 << 20, workByCap[0]?.spilled ?? 0);
      for (const entry of workByCap) {
        expect(
          entry.spilled,
          `slack ${String(entry.slackK)}K spilledBytes vs 0K`,
        ).toBeLessThanOrEqual(tightSpill * 3);
      }

      // Compare exact SQL results (including decimal sum strings to the last digit!) with PGlite.
      const sample = rows.slice(0, 300).concat(rows.slice(small, small + 300));
      const ddl =
        "CREATE TABLE w_sweep (id INT PRIMARY KEY, p INT, o INT, a INT, v NUMERIC, t0 TEXT, t1 TEXT, t2 TEXT, t3 TEXT, t4 TEXT, t5 TEXT)";
      const tuples = sample.map((r, idx) => {
        const scale = idx % 3;
        const coeff = r[3] as bigint;
        const digits = coeff.toString().padStart(scale + 1, "0");
        const numLit = scale === 0 ? digits : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
        return `(${String(idx + 1)},${String(r[0])},${String(r[1])},${String(r[2])},${numLit},'${String(r[4])}','${String(r[5])}','${String(r[6])}','${String(r[7])}','${String(r[8])}','${String(r[9])}')`;
      });
      await pg.exec(
        `DROP TABLE IF EXISTS w_sweep; ${ddl}; INSERT INTO w_sweep VALUES ${tuples.join(",")}`,
      );
      const be = new MemoryBackend();
      const db = await MinnowDatabase.open({ backend: be, memoryLimitBytes: 24 << 20 });
      try {
        await db.execute(ddl);
        await db.execute(`INSERT INTO w_sweep VALUES ${tuples.join(",")}`);
        const sql =
          "SELECT p, o, lag(o, a) OVER (PARTITION BY p ORDER BY o) AS l, sum(v) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)::text AS s FROM w_sweep ORDER BY p, o";
        const pgOut = (await pg.query(sql)).rows;
        const mnOut = (await db.query(sql)).rows();
        expect(mnOut).toEqual(pgOut);
      } finally {
        await db.close();
      }
      reach.reach("pglite exact order and window results");
    },
    120_000,
  );

  it.each(seedsFor("sort-runs-types-and-merge", [3011, 4099]))(
    "unconstrained NUMERIC, chunk shrink/restore, balanced merge, wide/narrow mix, and pool grow (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rng = mulberry32(seed);

      // 1. Standalone unconstrained NUMERIC sort with 0 free grant room and 48 KiB partial grant,
      //    plus chunk-size restore once grant room recovers.
      {
        const numTypes: readonly PhysicalType[] = [INT, ANYNUM, TEXT, TEXT, TEXT, TEXT];
        const rows: Row[] = Array.from({ length: 2_400 }, (_, i) => [
          i,
          BigInt(Math.floor(rng() * 1_000_000) - 500_000),
          `k${String(Math.floor(rng() * 10_000)).padStart(5, "0")}`,
          "a".repeat(32),
          "b".repeat(32),
          "c".repeat(32),
        ]);
        const minimum = sortMinimumBytes(numTypes);
        const scaledHundredths = (row: Row): bigint => {
          const id = Number(row[0]);
          const scale = (id % 512) % 3;
          const mult = scale === 0 ? 100n : scale === 1 ? 10n : 1n;
          return BigInt(String(row[1])) * mult;
        };
        for (const leaveFree of [48 * 1024, 0]) {
          const governor = new Governor(32 << 20);
          const grant = await governor.admit({
            label: "num-tight",
            minimumBytes: minimum,
            spillable: true,
          });
          const filler = await governor.admit({
            label: "filler",
            minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
            spillable: false,
          });
          const spill = new MemorySpillService();
          const sink = new CollectSink();
          const op = new SortOperator(
            { types: numTypes, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
            { grant, spill, queryId: leaveFree === 0 ? 201 : 202 },
            sink,
          );
          const actualPin = Math.max(0, grant.held - grant.allocated - leaveFree);
          if (actualPin > 0) expect(grant.allocate(actualPin)).toBe(true);
          try {
            await drive(new ArraySource(batchesOf(numTypes, rows, { batchRows: 512 })), op);
            await op.closed;
            expectExactSortedOrder(sink.rows, rows.length, scaledHundredths);
            expect(op.profile.runs).toBeGreaterThan(0);
            expect(op.profile.runs).toBeLessThan(80);
            expect(op.profile.mergePasses).toBeLessThanOrEqual(4);
            if (leaveFree > 0) {
              expect(op.profile.loans).toBe(0);
              reach.reach("shrunk store chunk batches under partial grant");
            } else {
              reach.reach("unconstrained numeric batched under tight grant");
            }
          } finally {
            if (actualPin > 0) grant.free(actualPin);
            op.abort(new Error("cleanup"));
            await op.closed;
            grant.close();
            filler.close();
          }
          expect(governor.usedBytes).toBe(0);
          expect(governor.loanedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }

        // Chunk-size restore: start with governor pinned and grant pinned to 12 KiB free (forces
        // chunk shrink on the first 32 rows), then free the grant pin and push 24,000 more rows ->
        // `chunkRows` restores to `#defaultChunkRows` so remaining rows pack densely into fewer runs.
        {
          const extraRows: Row[] = Array.from({ length: 24_000 }, (_, i) => [
            i,
            BigInt(Math.floor(rng() * 1_000_000)),
            `r${String(i).padStart(5, "0")}`,
            "a",
            "b",
            "c",
          ]);
          const governor = new Governor(32 << 20);
          const grant = await governor.admit({
            label: "chunk-restore",
            minimumBytes: minimum,
            spillable: true,
          });
          const filler = await governor.admit({
            label: "filler",
            minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
            spillable: false,
          });
          const spill = new MemorySpillService();
          const sink = new CollectSink();
          const op = new SortOperator(
            { types: numTypes, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
            { grant, spill, queryId: 206 },
            sink,
          );
          let actualPin = Math.max(0, grant.held - grant.allocated - 12 * 1024);
          if (actualPin > 0) expect(grant.allocate(actualPin)).toBe(true);
          try {
            const pinned = batchesOf(numTypes, extraRows.slice(0, 32), { batchRows: 32 });
            for (const b of pinned) if (op.push(b) === "blocked") await op.ready();
            if (actualPin > 0) {
              grant.free(actualPin);
              actualPin = 0;
            }
            const rest = batchesOf(numTypes, extraRows.slice(32), { batchRows: 512 });
            for (const b of rest) if (op.push(b) === "blocked") await op.ready();
            await op.finish();
            await op.closed;
            expect(sink.rows).toHaveLength(extraRows.length);
            expect(op.profile.loans).toBe(0);
            // With chunk restore, the remaining 23,968 rows restore to full chunks (7 runs);
            // staying stuck at 16-row chunks wastes per-chunk overhead (9 runs).
            expect(op.profile.runs).toBeLessThanOrEqual(7);
            reach.reach("chunk size restored after grant recovers");
          } finally {
            if (actualPin > 0) grant.free(actualPin);
            op.abort(new Error("cleanup"));
            await op.closed;
            grant.close();
            filler.close();
          }
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }

        // Wide (>64 KiB) decimal payload value: `decimalRowBytes` detects it in `#makeRoom` and
        // writes it directly without taking an unnecessary narrow progress loan.
        {
          const wideTypes: readonly PhysicalType[] = [INT, ANYNUM];
          const big = 1n << 600_000n;
          const n = 200;
          const wideBatch: Batch = {
            length: n,
            selection: null,
            columns: [
              vectorOf(
                INT,
                Array.from({ length: n }, (_, i) => n - i),
              ),
              {
                form: "flat",
                type: ANYNUM,
                length: n,
                validity: null,
                data: {
                  layout: "decimal",
                  scale: null,
                  scales: new Uint16Array(n),
                  coefficients: {
                    repr: "wide",
                    values: Array.from({ length: n }, (_, i) => (i === 5 ? big : BigInt(i))),
                  },
                  specials: null,
                },
              },
            ],
          };
          const wideMin = sortMinimumBytes(wideTypes);
          const governor = new Governor(32 << 20);
          const grant = await governor.admit({
            label: "wide-dec-row",
            minimumBytes: wideMin,
            spillable: true,
          });
          const filler = await governor.admit({
            label: "filler",
            minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
            spillable: false,
          });
          const spill = new MemorySpillService();
          const sink = new CollectSink();
          const op = new SortOperator(
            { types: wideTypes, keys: [asc(0)], limit: null, offset: 0, withTies: false },
            { grant, spill, queryId: 207 },
            sink,
          );
          let actualPin = Math.max(0, grant.held - grant.allocated - 40 * 1024);
          if (actualPin > 0) expect(grant.allocate(actualPin)).toBe(true);
          try {
            if (op.push(wideBatch) === "blocked") await op.ready();
            if (actualPin > 0) {
              grant.free(actualPin);
              actualPin = 0;
            }
            await op.finish();
            await op.closed;
            expect(sink.rows).toHaveLength(n);
            expect(op.profile.loans).toBe(0);
          } finally {
            if (actualPin > 0) grant.free(actualPin);
            op.abort(new Error("cleanup"));
            await op.closed;
            grant.close();
            filler.close();
          }
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }

      // 2. Multi-pass smallest-first balanced merge with exact sorted-order verification.
      {
        const types: readonly PhysicalType[] = [INT, TEXT, BIG, DBL];
        const count = 24_000;
        const pad = "m".repeat(420);
        const rows: Row[] = Array.from({ length: count }, (_, i) => [
          i,
          `${String(Math.floor(rng() * 1_000_000)).padStart(7, "0")}-${pad}`,
          BigInt(i),
          i * 0.5,
        ]);
        const minimum = sortMinimumBytes(types);
        const governor = new Governor(sortGovernorCap(minimum, 0));
        const grant = await governor.admit({
          label: "balanced-merge",
          minimumBytes: minimum,
          spillable: true,
        });
        const filler = await governor.admit({
          label: "filler",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        const spill = new MemorySpillService();
        const sink = new CollectSink();
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 203 },
          sink,
        );
        try {
          await drive(new ArraySource(batchesOf(types, rows, { batchRows: 256 })), op);
          await op.closed;
          expectExactSortedOrder(sink.rows, count, (r) => String(r[1]));
          expect(op.profile.runs).toBeGreaterThan(16);
          expect(op.profile.mergePasses).toBeGreaterThan(1);
          expect(op.profile.spilledBytes).toBeLessThan(35 << 20);
          reach.reach("multi-pass smallest-first balanced merge");
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          filler.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }

      // 3. Narrow runs mixed with 2 wide (450 KiB) rows: collapses narrow runs before 2-way wide
      //    merge AND keeps wide runs out of narrow batch merges; exact order verified.
      {
        const types: readonly PhysicalType[] = [INT, TEXT];
        const rows: Row[] = Array.from({ length: 3_600 }, (_, i) => [
          i,
          i === 17 || i === 3_550
            ? `${String(i).padStart(7, "0")}-${"W".repeat(450 * 1024)}`
            : `${String(Math.floor(rng() * 1_000_000)).padStart(7, "0")}-${"n".repeat(700)}`,
        ]);
        const minimum = sortMinimumBytes(types);
        const governor = new Governor(sortGovernorCap(minimum, 0));
        const grant = await governor.admit({
          label: "wide-narrow-mix",
          minimumBytes: minimum,
          spillable: true,
        });
        const filler = await governor.admit({
          label: "filler",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        const spill = new MemorySpillService();
        const sink = new CollectSink();
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 204 },
          sink,
        );
        try {
          await drive(new ArraySource(batchesOf(types, rows, { batchRows: 256 })), op);
          await op.closed;
          expectExactSortedOrder(sink.rows, rows.length, (r) => String(r[1]));
          expect(op.profile.runs).toBeGreaterThan(4);
          // Narrow runs collapse without rewriting the 450 KiB wide runs: total spill ~9.4 MiB
          // (without wide-run tracking: ~11.2 MiB; without narrow collapse: >15 MiB).
          expect(op.profile.spilledBytes).toBeLessThan(10.5 * (1 << 20));
          expect(op.profile.mergePasses).toBeLessThanOrEqual(7);
          reach.reach("narrow runs collapsed before wide merge");
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          filler.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }

      // 4. Item B: prepareMerge recovers partial free grant room smaller than growInput; exact order verified.
      {
        const types: readonly PhysicalType[] = [INT, TEXT];
        const rows: Row[] = Array.from({ length: 24_000 }, (_, i) => [
          i,
          `${String(Math.floor(rng() * 1_000_000)).padStart(7, "0")}-${"p".repeat(600)}`,
        ]);
        const minimum = sortMinimumBytes(types);
        const governor = new Governor(32 << 20);
        const grant = await governor.admit({
          label: "partial-grow",
          minimumBytes: minimum,
          spillable: true,
        });
        const filler = await governor.admit({
          label: "filler",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        const spill = new MemorySpillService();
        const sink = new CollectSink();
        // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
        const origGrow = Pool.prototype.grow;
        let subPageGrowSucceeded = false;
        const spy = vi.spyOn(Pool.prototype, "grow").mockImplementation(function (
          this: Pool,
          bytes: number,
        ) {
          const ok = origGrow.call(this, bytes);
          if (ok && bytes > 0 && bytes <= 64 * 1024) subPageGrowSucceeded = true;
          return ok;
        });
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 205 },
          sink,
        );
        let pin = 0;
        let filler2: { close(): void } | null = null;
        try {
          for (const batch of batchesOf(types, rows, { batchRows: 256 })) {
            if (op.push(batch) === "blocked") await op.ready();
          }
          await op.reclaim();
          const govFree = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (govFree > 32 * 1024) {
            filler2 = await governor.admit({
              label: "filler2",
              minimumBytes: govFree - 32 * 1024,
              spillable: false,
            });
          }
          pin = Math.max(0, grant.held - grant.allocated);
          if (pin > 0) expect(grant.allocate(pin)).toBe(true);
          await op.finish();
          await op.closed;
          expectExactSortedOrder(sink.rows, rows.length, (r) => String(r[1]));
          expect(op.profile.runs).toBeGreaterThan(16);
          expect(subPageGrowSucceeded).toBe(true);
          reach.reach("pool grow recovers partial grant room");
        } finally {
          if (pin > 0) grant.free(pin);
          filler2?.close();
          spy.mockRestore();
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          filler.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
    },
    120_000,
  );

  it.each(seedsFor("sort-runs-wide-numeric-reserves", [7109, 8219]))(
    "wide multi-column NUMERIC and fixed NUMERIC sorts merge cleanly without second-loan refusals or extra passes (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rng = mulberry32(seed);
      const int = (k: number) => Math.floor(rng() * k);

      // 1. T1 regression: 45-digit and 100-digit unconstrained NUMERIC across 5 and 8 columns
      //    with the rest of the governor held elsewhere (never throws second-progress-loan 53200).
      for (const [digits, cols, n] of [
        [45, 8, 12_000],
        [100, 8, 16_000],
        [45, 5, 12_000],
      ] as const) {
        const types: PhysicalType[] = [INT, ...Array.from({ length: cols }, () => ANYNUM)];
        const wide = (): bigint => {
          let x = BigInt(1 + int(9));
          while (String(x).length < digits) x = x * 1_000_000_000n + BigInt(int(1e9));
          return x;
        };
        const batches: Batch[] = [];
        for (let at = 0; at < n; at += 512) {
          const len = Math.min(512, n - at);
          batches.push({
            length: len,
            selection: null,
            columns: types.map((t, c): Vector =>
              c === 0
                ? vectorOf(
                    INT,
                    Array.from({ length: len }, (_, i) => at + i),
                  )
                : {
                    form: "flat",
                    type: t,
                    length: len,
                    validity: null,
                    data: {
                      layout: "decimal",
                      scale: null,
                      scales: new Uint16Array(len),
                      coefficients: { repr: "wide", values: Array.from({ length: len }, wide) },
                      specials: null,
                    },
                  },
            ),
          });
        }
        const governor = new Governor(64 << 20);
        const spill = new MemorySpillService();
        const grant = await governor.admit({
          label: "wide-num-sort",
          minimumBytes: sortMinimumBytes(types),
          spillable: true,
        });
        const other = await governor.admit({
          label: "other-queries",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        const sink = new CollectSink();
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 500 + digits + cols },
          sink,
        );
        let pinBeforeFinish = 0;
        let filler2: { close(): void } | null = null;
        try {
          for (const batch of batches) {
            if (op.push(batch) === "blocked") await op.ready();
          }
          if (digits === 100) {
            // Pin both governor and grant after reclaim so `prepareMerge` runs strictly inside
            // the 1 MiB pool (forcing accurate wide-decimal cursor accounting to avoid a second loan).
            await op.reclaim();
            const govFree = governor.capBytes - governor.reserveBytes - governor.usedBytes;
            if (govFree > 0) {
              filler2 = await governor.admit({
                label: "wide-num-pin",
                minimumBytes: govFree,
                spillable: false,
              });
            }
            pinBeforeFinish = Math.max(0, grant.held - grant.allocated);
            if (pinBeforeFinish > 0) expect(grant.allocate(pinBeforeFinish)).toBe(true);
          }
          await op.finish();
          await op.closed;
          expectExactSortedOrder(sink.rows, n, (r) => BigInt(String(r[1])));
          expect(op.profile.runs).toBeGreaterThan(2);
          // Bounded merge passes (T4): 45-digit merges in <= 2 passes; pinned 100-digit in <= 4.
          expect(op.profile.mergePasses).toBeLessThanOrEqual(4);
          reach.reach("wide numeric multi-column merge without second loan");
        } finally {
          if (pinBeforeFinish > 0) grant.free(pinBeforeFinish);
          filler2?.close();
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          other.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(governor.loanedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }

      // 2. T4 regression: fixed-precision NUMERIC(12,2) across 5 columns with memory held elsewhere
      //    uses exact 1x cursor sizing (not 2x), keeping mergePasses <= 2.
      {
        const NUM12: PhysicalType = { kind: "decimal", precision: 12, scale: 2 };
        const types: PhysicalType[] = [INT, NUM12, NUM12, NUM12, NUM12, NUM12];
        const n = 60_000;
        const batches: Batch[] = [];
        for (let at = 0; at < n; at += 512) {
          const len = Math.min(512, n - at);
          batches.push({
            length: len,
            selection: null,
            columns: types.map((t, c): Vector =>
              c === 0
                ? vectorOf(
                    INT,
                    Array.from({ length: len }, (_, i) => at + i),
                  )
                : {
                    form: "flat",
                    type: t,
                    length: len,
                    validity: null,
                    data: {
                      layout: "decimal",
                      scale: 2,
                      scales: null,
                      coefficients: {
                        repr: "safe",
                        values: Float64Array.from({ length: len }, () => int(1_000_000_000)),
                      },
                      specials: null,
                    },
                  },
            ),
          });
        }
        const governor = new Governor(64 << 20);
        const spill = new MemorySpillService();
        const grant = await governor.admit({
          label: "fixed-num-sort",
          minimumBytes: sortMinimumBytes(types),
          spillable: true,
        });
        const other = await governor.admit({
          label: "other-queries",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        const sink = new CollectSink();
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 599 },
          sink,
        );
        let pinBeforeFinish = 0;
        let filler2: { close(): void } | null = null;
        try {
          for (const batch of batches) {
            if (op.push(batch) === "blocked") await op.ready();
          }
          await op.reclaim();
          const govFree = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (govFree > 0) {
            filler2 = await governor.admit({
              label: "fixed-num-pin",
              minimumBytes: govFree,
              spillable: false,
            });
          }
          pinBeforeFinish = Math.max(0, grant.held - grant.allocated);
          if (pinBeforeFinish > 0) expect(grant.allocate(pinBeforeFinish)).toBe(true);
          await op.finish();
          await op.closed;
          expectExactSortedOrder(sink.rows, n, (r) => BigInt(String(r[1])));
          expect(op.profile.runs).toBeGreaterThan(10);
          // Exact 1x non-wide decimal cursor sizing merges all ~15 runs in 1 pass inside the 1 MiB
          // pool (pessimistic 2x sizing splits them across 2+ passes).
          expect(op.profile.mergePasses).toBe(1);
        } finally {
          if (pinBeforeFinish > 0) grant.free(pinBeforeFinish);
          filler2?.close();
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          other.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }

      // 3. T1 SQL: two concurrent 45-digit 8-column NUMERIC sorts at 24 MB + lag window at 22 MB.
      {
        const be = new MemoryBackend();
        const setup = await MinnowDatabase.open({ backend: be, memoryLimitBytes: 128 << 20 });
        await setup.execute("CREATE TABLE wn (id INT PRIMARY KEY, x NUMERIC, y NUMERIC)");
        await setup.execute(
          "INSERT INTO wn SELECT g, (repeat('9', 24) || lpad((g % 10000)::text, 4, '0'))::numeric, (repeat('8', 20) || lpad(((g*7919) % 10000)::text, 4, '0'))::numeric FROM generate_series(1, 6000) t(g)",
        );
        await setup.close();

        const db24 = await MinnowDatabase.open({ backend: be, memoryLimitBytes: 24 << 20 });
        try {
          const q =
            "SELECT count(*)::int AS c FROM (SELECT id, x*y n1, (x+1)*y n2, (x+2)*y n3, (x+3)*y n4, (x+4)*y n5, (x+5)*y n6, (x+6)*y n7, (x+7)*y n8 FROM wn ORDER BY n1, id) q";
          const [r1, r2] = await Promise.all([db24.query(q), db24.query(q)]);
          expect(r1.rows()).toEqual([{ c: 6000 }]);
          expect(r2.rows()).toEqual([{ c: 6000 }]);
        } finally {
          await db24.close();
        }

        const db22 = await MinnowDatabase.open({ backend: be, memoryLimitBytes: 22 << 20 });
        try {
          const r = await db22.query(
            "SELECT count(*)::int AS c FROM (SELECT id, lag(x*y, 1) OVER (PARTITION BY (id % 50) ORDER BY (x+1)*y, id) l FROM wn) q",
          );
          expect(r.rows()).toEqual([{ c: 6000 }]);
        } finally {
          await db22.close();
        }
      }

      // 4. Item 1: wide 200-digit NUMERIC with NULL fractions 0%..100% under reclaim + pinning
      //    (shared `wideDecimalSlotBytes` keeps encode reserves and decode charges exact for NULLs).
      for (const nullRate of [0, 0.25, 0.5, 0.95, 1.0]) {
        const types: PhysicalType[] = [INT, ANYNUM];
        const min = sortMinimumBytes(types);
        const rowsN = nullRate === 0.95 ? 16_000 : 4_000;
        const governor = new Governor(Math.ceil(((min + (1 << 20)) * 8) / 7) + 65_536);
        const grant = await governor.admit({
          label: "wide-null-num",
          minimumBytes: min,
          spillable: true,
        });
        const others: Array<{ close(): void }> = [];
        const grab = () => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (free > 0) {
            const g = governor.tryAdmit({ label: "other", minimumBytes: free, spillable: false });
            if (g !== null) others.push(g);
          }
        };
        grab();
        const spill = new MemorySpillService();
        const sink = new CollectSink();
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 540 },
          sink,
        );
        try {
          for (let at = 0; at < rowsN; at += 512) {
            const len = Math.min(512, rowsN - at);
            const validity = new Uint32Array((len + 31) >>> 5).fill(0xffff_ffff);
            let anyNull = false;
            const values: bigint[] = new Array<bigint>(len);
            for (let i = 0; i < len; i++) {
              if (rng() < nullRate) {
                anyNull = true;
                validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
                values[i] = 0n;
              } else {
                values[i] = 10n ** 199n + BigInt(int(1_000_000_000));
              }
            }
            const batch: Batch = {
              length: len,
              selection: null,
              columns: [
                vectorOf(
                  INT,
                  Array.from({ length: len }, (_, i) => at + i),
                ),
                {
                  form: "flat",
                  type: ANYNUM,
                  length: len,
                  validity: anyNull ? validity : null,
                  data: {
                    layout: "decimal",
                    scale: null,
                    scales: new Uint16Array(len),
                    coefficients: { repr: "wide", values },
                    specials: null,
                  },
                },
              ],
            };
            if (op.push(batch) === "blocked") await op.ready();
            await op.reclaim();
            grab();
          }
          await op.finish();
          await op.closed;
          expect(sink.rows).toHaveLength(rowsN);
          // Verify non-null values ascending and all NULLs last.
          let seenNull = false;
          let prevVal: bigint | null = null;
          for (const row of sink.rows) {
            const v = row[1];
            if (v === null) {
              seenNull = true;
            } else {
              expect(seenNull).toBe(false);
              const cur = BigInt(String(v));
              if (prevVal !== null) expect(cur >= prevVal).toBe(true);
              prevVal = cur;
            }
          }
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          for (const o of others) o.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
      reach.reach("wide numeric with nulls across 0..100%");

      // 5. Item 2: 32 and 64 narrow unbounded NUMERIC and 32 TEXT columns at <= 8 MiB cap after
      //    reclaim keep staging bounded (batching runs instead of 1 run/row) and shrink their step
      //    chunk instead of throwing MINNOW_VALUE_TOO_LARGE.
      for (const cfg of [
        { kind: "any" as const, cols: 32, rowsN: 1_500 },
        { kind: "any" as const, cols: 64, rowsN: 600 },
        { kind: "text" as const, cols: 32, rowsN: 1_500 },
      ]) {
        const { kind, cols, rowsN } = cfg;
        const colType: PhysicalType = kind === "any" ? ANYNUM : TEXT;
        const types: PhysicalType[] = [INT, ...Array.from({ length: cols }, () => colType)];
        const min = sortMinimumBytes(types);
        const cap = Math.ceil(((min + (1 << 20)) * 8) / 7) + 65_536;
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: `narrow${String(cols)}-${kind}`,
          minimumBytes: min,
          spillable: true,
        });
        const others: Array<{ close(): void }> = [];
        const grab = () => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (free > 0) {
            const g = governor.tryAdmit({ label: "other", minimumBytes: free, spillable: false });
            if (g !== null) others.push(g);
          }
        };
        grab();
        const spill = new MemorySpillService();
        const sink = new CollectSink();
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 545 },
          sink,
        );
        const batches: Batch[] = [];
        for (let at = 0; at < rowsN; at += 256) {
          const len = Math.min(256, rowsN - at);
          if (kind === "any") {
            batches.push({
              length: len,
              selection: null,
              columns: types.map((t, c): Vector =>
                c === 0
                  ? vectorOf(
                      INT,
                      Array.from({ length: len }, (_, i) => at + i),
                    )
                  : {
                      form: "flat",
                      type: t,
                      length: len,
                      validity: null,
                      data: {
                        layout: "decimal",
                        scale: null,
                        scales: new Uint16Array(len),
                        coefficients: {
                          repr: "safe",
                          values: Float64Array.from({ length: len }, () => int(50)),
                        },
                        specials: null,
                      },
                    },
              ),
            });
          } else {
            const sub: Row[] = Array.from({ length: len }, (_, i) => [
              at + i,
              ...Array.from({ length: cols }, () => `k${String(int(50)).padStart(3, "0")}`),
            ]);
            batches.push(...batchesOf(types, sub, { batchRows: len }));
          }
        }
        try {
          for (const b of batches) {
            if (op.push(b) === "blocked") await op.ready();
            await op.reclaim();
            grab();
          }
          await op.finish();
          await op.closed;
          expect(op.profile.runs).toBeLessThanOrEqual(64);
          if (kind === "any") expectExactSortedOrder(sink.rows, rowsN, (r) => BigInt(String(r[1])));
          else expectExactSortedOrder(sink.rows, rowsN, (r) => String(r[1]));
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          for (const o of others) o.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
      // Step-shrink when `this.store.appendNeed + ioBytes` exceeds the 1 MiB governor reserve:
      // 32 narrow ANYNUM columns + 1 TEXT column carrying 58 KiB rows (<= 64 KiB threshold) with
      // `chunkRows = 2048` shrinks `this.store.chunkRows` in `#makeRoom` instead of throwing
      // `ValueTooLargeError`.
      {
        const types: PhysicalType[] = [INT, ...Array.from({ length: 32 }, () => ANYNUM), TEXT];
        const min = sortMinimumBytes(types);
        const cap = Math.ceil(((min + (1 << 20)) * 8) / 7) + 65_536;
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: "step-shrink-reserve",
          minimumBytes: min,
          spillable: true,
        });
        const others: Array<{ close(): void }> = [];
        const grab = () => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (free > 0) {
            const g = governor.tryAdmit({ label: "other", minimumBytes: free, spillable: false });
            if (g !== null) others.push(g);
          }
        };
        grab();
        const spill = new MemorySpillService();
        const sink = new CollectSink();
        const op = new SortOperator(
          { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 546, chunkRows: 2048 },
          sink,
        );
        const bigStr = "x".repeat(58 * 1024);
        const makeBatch = (offset: number, len: number): Batch => ({
          length: len,
          selection: null,
          columns: types.map((t, c): Vector =>
            c === 0
              ? vectorOf(
                  INT,
                  Array.from({ length: len }, (_, i) => offset + i),
                )
              : c === types.length - 1
                ? vectorOf(
                    TEXT,
                    Array.from({ length: len }, () => bigStr),
                  )
                : {
                    form: "flat",
                    type: t,
                    length: len,
                    validity: null,
                    data: {
                      layout: "decimal",
                      scale: null,
                      scales: new Uint16Array(len),
                      coefficients: {
                        repr: "safe",
                        values: Float64Array.from({ length: len }, () => int(50)),
                      },
                      specials: null,
                    },
                  },
          ),
        });
        try {
          if (op.push(makeBatch(0, 32)) === "blocked") await op.ready();
          await op.reclaim();
          grab();
          if (op.push(makeBatch(32, 32)) === "blocked") await op.ready();
          await op.finish();
          await op.closed;
          expectExactSortedOrder(sink.rows, 64, (r) => BigInt(String(r[1])));
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          for (const o of others) o.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
      reach.reach("narrow 32-column post-reclaim step shrink");

      // 6. Item 3: deterministic proofs for `finalOutputReserve`, `stageReserve`, and `pinTwoWayStep`.
      const runPinnedWide = async (
        label: string,
        digits: number,
        cols: number,
        rowsN: number,
        reclaimEvery: number,
        misalignReads: boolean,
      ) => {
        const types: PhysicalType[] = [INT, ...Array.from({ length: cols }, () => ANYNUM)];
        const min = sortMinimumBytes(types);
        const cap = Math.ceil(((min + (1 << 20)) * 8) / 7) + 65_536;
        const governor = new Governor(cap);
        const spill = new MemorySpillService();
        if (misalignReads) {
          const origCreate = spill.create.bind(spill);
          spill.create = async (id) => {
            const file = await origCreate(id);
            const origRead = file.read.bind(file);
            file.read = async (ref) => {
              const b = await origRead(ref);
              const shifted = new Uint8Array(b.length + 1);
              shifted.set(b, 1);
              return shifted.subarray(1);
            };
            return file;
          };
        }
        const grant = await governor.admit({ label, minimumBytes: min, spillable: true });
        const others: Array<{ close(): void }> = [];
        const grab = () => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (free > 0) {
            const g = governor.tryAdmit({ label: "other", minimumBytes: free, spillable: false });
            if (g !== null) others.push(g);
          }
        };
        grab();
        const big = (): bigint => {
          let x = BigInt(1 + int(9));
          for (let d = 1; d < digits; d += 9) x = x * 1_000_000_000n + BigInt(int(1e9));
          return x;
        };
        let rowsOut = 0;
        let prevKey: bigint | null = null;
        const op = new SortOperator(
          { types, keys: [asc(1)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 550 },
          {
            push(b) {
              const col = b.columns[1];
              if (col?.form === "flat" && col.data.layout === "decimal") {
                const cf = col.data.coefficients;
                if (cf.repr === "wide") {
                  for (let i = 0; i < b.length; i++) {
                    const cur = cf.values[i] ?? 0n;
                    if (prevKey !== null && cur < prevKey) throw new Error("out of order");
                    prevKey = cur;
                  }
                }
              }
              rowsOut += b.length;
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        let pin = 0;
        try {
          let bi = 0;
          for (let at = 0; at < rowsN; at += 512) {
            const len = Math.min(512, rowsN - at);
            const batch: Batch = {
              length: len,
              selection: null,
              columns: types.map((t, c): Vector =>
                c === 0
                  ? vectorOf(
                      INT,
                      Array.from({ length: len }, (_, i) => at + i),
                    )
                  : {
                      form: "flat",
                      type: t,
                      length: len,
                      validity: null,
                      data: {
                        layout: "decimal",
                        scale: null,
                        scales: new Uint16Array(len),
                        coefficients: { repr: "wide", values: Array.from({ length: len }, big) },
                        specials: null,
                      },
                    },
              ),
            };
            if (op.push(batch) === "blocked") await op.ready();
            if (reclaimEvery > 0 && ++bi % reclaimEvery === 0) {
              await op.reclaim();
              grab();
            }
          }
          await op.reclaim();
          grab();
          pin = Math.max(0, grant.held - grant.allocated);
          if (pin > 0) expect(grant.allocate(pin)).toBe(true);
          await op.finish();
          await op.closed;
          expect(rowsOut).toBe(rowsN);
          return {
            runs: op.profile.runs,
            passes: op.profile.mergePasses,
            loans: op.profile.loans,
          };
        } finally {
          if (pin > 0) grant.free(pin);
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          for (const o of others) o.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      };

      // (a) Fails with 53200 second loan when `finalOutputReserve` is removed.
      await runPinnedWide("final-out-res", 60, 8, 9_000, 1, false);
      reach.reach("final merge output reserve prevents second loan");
      // (b) Takes 50 merge loans when `stageReserve` is removed (0 with exact stage reserve).
      const stageProfile = await runPinnedWide("stage-res", 200, 8, 8_000, 0, true);
      expect(stageProfile.loans).toBe(0);
      reach.reach("intermediate stage reserve prevents merge loans");
      // (c) Fails with 53200 second loan when `pinTwoWayStep` is removed.
      await runPinnedWide("pin-2way", 1_000, 8, 2_000, 1, false);
      reach.reach("two-way merge pin handles oversized wide-decimal runs");

      // 7. Item 5 (`S3-slot-round-down`): `wideDecimalSlotBytes` must round up 64-bit limbs and
      //    never undercharge `decodePage` relative to `bigintBytes`.
      expect(wideDecimalSlotBytes(1)).toBe(24);
      expect(wideDecimalSlotBytes(8)).toBe(24);
      expect(wideDecimalSlotBytes(9)).toBe(32);
      expect(wideDecimalSlotBytes(17)).toBe(40);
      {
        const sampleVals = Array.from(
          { length: 24 },
          (_, k) => (1n << BigInt((k + 1) * 8 - 2)) + 3n,
        );
        const vec: Vector = {
          form: "flat",
          type: ANYNUM,
          length: sampleVals.length,
          validity: null,
          data: {
            layout: "decimal",
            scale: null,
            scales: new Uint16Array(sampleVals.length),
            coefficients: { repr: "wide", values: sampleVals },
            specials: null,
          },
        };
        const unlimited = { allocate: () => true, free: () => undefined };
        const writer = new PageWriter(unlimited, 16 * 1024);
        const encoded = writer.encode(
          { queryId: 1, run: 0, partition: 0, sequence: 0 },
          [vec],
          sampleVals.length,
        );
        expect(encoded).not.toBeNull();
        if (encoded !== null) {
          const decoded = decodePage(encoded, [ANYNUM], unlimited);
          expect("needed" in decoded).toBe(false);
          if (!("needed" in decoded)) {
            expect(decoded.charged).toBe(writer.lastWideBytes);
            let sum = 0;
            for (const v of sampleVals) sum += bigintBytes(v);
            expect(decoded.charged).toBeGreaterThanOrEqual(sum);
          }
        }
      }

      // 8. 1-row wide-decimal pages written via `#writeRow`
      //    (8 cols x 260,000 bits => ~260 KiB encoded + ~260 KiB decoded = ~520 KiB held/row)
      //    must observe `lastWideBytes` so Phase 2 reserves the full workspace in one loan.
      {
        const types: PhysicalType[] = [
          INT,
          ANYNUM,
          ANYNUM,
          ANYNUM,
          ANYNUM,
          ANYNUM,
          ANYNUM,
          ANYNUM,
          ANYNUM,
        ];
        const min = sortMinimumBytes(types);
        const cap = Math.ceil(((min + (1 << 20)) * 8) / 7) + 65_536;
        const governor = new Governor(cap);
        const spill = new MemorySpillService();
        const grant = await governor.admit({
          label: "one-row-wide-dec",
          minimumBytes: min,
          spillable: true,
        });
        const others: Array<{ close(): void }> = [];
        const grab = () => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (free > 0) {
            const g = governor.tryAdmit({ label: "other", minimumBytes: free, spillable: false });
            if (g !== null) others.push(g);
          }
        };
        grab();
        const baseBig = 1n << 260_000n;
        let rowsOut = 0;
        let prevKey: number | null = null;
        const op = new SortOperator(
          { types, keys: [asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 551 },
          {
            push(b) {
              const col = b.columns[0];
              if (col?.form === "flat" && col.data.layout === "i32") {
                for (let i = 0; i < b.length; i++) {
                  const cur = col.data.values[i] ?? 0;
                  if (prevKey !== null && cur < prevKey) throw new Error("out of order");
                  prevKey = cur;
                }
              }
              rowsOut += b.length;
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        let pin = 0;
        try {
          const rowsN = 10;
          for (let at = 0; at < rowsN; at += 2) {
            const len = Math.min(2, rowsN - at);
            const batch: Batch = {
              length: len,
              selection: null,
              columns: types.map((t, c): Vector =>
                c === 0
                  ? vectorOf(
                      INT,
                      Array.from({ length: len }, (_, i) => ((at + i) * 7919) % 1000),
                    )
                  : {
                      form: "flat",
                      type: t,
                      length: len,
                      validity: null,
                      data: {
                        layout: "decimal",
                        scale: null,
                        scales: new Uint16Array(len),
                        coefficients: {
                          repr: "wide",
                          values: Array.from(
                            { length: len },
                            (_, i) => baseBig + BigInt(at + i) + BigInt(c),
                          ),
                        },
                        specials: null,
                      },
                    },
              ),
            };
            if (op.push(batch) === "blocked") await op.ready();
            await op.reclaim();
            grab();
          }
          pin = Math.max(0, grant.held - grant.allocated);
          if (pin > 0) expect(grant.allocate(pin)).toBe(true);
          await op.finish();
          await op.closed;
          expect(rowsOut).toBe(rowsN);
        } finally {
          if (pin > 0) grant.free(pin);
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          for (const o of others) o.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }
      reach.reach("one-row wide decimal page observed and merged");
    },
    heavyTestTimeout(180_000),
  );

  it.each(seedsFor("sort-runs-page-budget", [9101, 9203]))(
    "enforces unified spill-page budget across all types, column counts 1-64, value sizes, NULL rates, and SQL wide NUMERIC (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rng = mulberry32(seed);
      const int = (bound: number) => Math.floor(rng() * bound);
      const bigDigits = (digits: number): bigint => {
        let x = BigInt(1 + int(9));
        for (let d = 1; d < digits; d += 9) x = x * 1_000_000_000n + BigInt(int(1_000_000_000));
        return int(2) === 0 ? x : -x;
      };

      const BYTES_TYPE: PhysicalType = { kind: "bytes" };
      const JSONB_TYPE: PhysicalType = { kind: "json", binary: true };
      const ARR_TYPE: PhysicalType = { kind: "array", element: INT };

      interface Shape {
        readonly label: string;
        readonly types: readonly PhysicalType[];
        readonly rowsN: number;
        readonly batchSize: number;
        readonly nullRate: number;
        readonly digits?: number;
        readonly textLen?: number;
        readonly keyCol: number;
      }
      const shapes: readonly Shape[] = [
        // Long NUMERIC shapes that previously failed with second progress loan / VALUE_TOO_LARGE:
        {
          label: "num-2x3000d",
          types: [INT, ANYNUM, ANYNUM],
          rowsN: 400,
          batchSize: 64,
          nullRate: 0,
          digits: 3_000,
          keyCol: 1,
        },
        {
          label: "num-4x3500d",
          types: [INT, ANYNUM, ANYNUM, ANYNUM, ANYNUM],
          rowsN: 240,
          batchSize: 64,
          nullRate: 0.25,
          digits: 3_500,
          keyCol: 1,
        },
        {
          label: "num-40x300d",
          types: [INT, ...Array.from({ length: 40 }, () => ANYNUM)],
          rowsN: 240,
          batchSize: 64,
          nullRate: 0.1,
          digits: 300,
          keyCol: 1,
        },
        {
          label: "num-64-mixed",
          types: [INT, ...Array.from({ length: 64 }, () => ANYNUM)],
          rowsN: 320,
          batchSize: 64,
          nullRate: 0.5,
          digits: 180,
          keyCol: 1,
        },
        // TEXT, BYTEA, JSONB, ARRAY, and mixed multi-column schemas from 1 B to ~90 KiB:
        {
          label: "text-wide-90k",
          types: [INT, TEXT, TEXT],
          rowsN: 48,
          batchSize: 16,
          nullRate: 0.2,
          textLen: 45_000,
          keyCol: 1,
        },
        {
          label: "bytea-16cols",
          types: [INT, ...Array.from({ length: 16 }, () => BYTES_TYPE)],
          rowsN: 256,
          batchSize: 64,
          nullRate: 0.3,
          textLen: 400,
          keyCol: 0,
        },
        {
          label: "json-arr-mixed",
          types: [INT, JSONB_TYPE, ARR_TYPE, ANYNUM, TEXT, BYTES_TYPE],
          rowsN: 300,
          batchSize: 64,
          nullRate: 0.2,
          digits: 600,
          textLen: 1_200,
          keyCol: 1,
        },
      ];

      for (const shape of shapes) {
        const min = sortMinimumBytes(shape.types);
        const cap = Math.ceil(((min + (1 << 20)) * 8) / 7) + 65_536;
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: shape.label,
          minimumBytes: min,
          spillable: true,
        });
        const others: Array<{ close(): void }> = [];
        const grab = () => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (free > 0) {
            const g = governor.tryAdmit({ label: "other", minimumBytes: free, spillable: false });
            if (g !== null) others.push(g);
          }
        };
        grab();
        const spill = new MemorySpillService();
        let rowsOut = 0;
        const seen = new Uint8Array(shape.rowsN);
        const op = new SortOperator(
          {
            types: shape.types,
            keys: [asc(shape.keyCol), asc(0)],
            limit: null,
            offset: 0,
            withTies: false,
          },
          { grant, spill, queryId: 560 },
          {
            push(b) {
              const idCol = b.columns[0];
              if (idCol?.form === "flat" && idCol.data.layout === "i32") {
                for (let i = 0; i < b.length; i++) {
                  const id = idCol.data.values[i] ?? -1;
                  if (id < 0 || id >= shape.rowsN || seen[id] === 1)
                    throw new Error(`bad id ${String(id)}`);
                  seen[id] = 1;
                }
              }
              rowsOut += b.length;
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        const makeCol = (t: PhysicalType, at: number, len: number, colIdx: number): Vector => {
          if (colIdx === 0) {
            return vectorOf(
              INT,
              Array.from({ length: len }, (_, i) => at + i),
            );
          }
          if (t.kind === "decimal") {
            const validity = new Uint32Array((len + 31) >>> 5).fill(0xffff_ffff);
            let anyNull = false;
            const values = new Array<bigint>(len);
            const digits = shape.digits ?? 200;
            for (let i = 0; i < len; i++) {
              if (rng() < shape.nullRate) {
                anyNull = true;
                validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
                values[i] = 0n;
              } else {
                values[i] = bigDigits(digits);
              }
            }
            return {
              form: "flat",
              type: t,
              length: len,
              validity: anyNull ? validity : null,
              data: {
                layout: "decimal",
                scale: null,
                scales: new Uint16Array(len),
                coefficients: { repr: "wide", values },
                specials: null,
              },
            };
          }
          if (t.kind === "bytes") {
            const width = shape.textLen ?? 128;
            const vals = Array.from({ length: len }, () =>
              rng() < shape.nullRate ? null : `b${String(int(1000))}${"z".repeat(width)}`,
            );
            return vectorOf(BYTES_TYPE, vals);
          }
          if (t.kind === "json") {
            const vals = Array.from({ length: len }, () =>
              rng() < shape.nullRate ? null : `{"k":${String(int(500))},"p":"${"j".repeat(64)}"}`,
            );
            return vectorOf(JSONB_TYPE, vals);
          }
          if (t.kind === "array") {
            const vals = Array.from({ length: len }, () =>
              rng() < shape.nullRate ? null : `[${String(int(500))},${String(int(50))}]`,
            );
            return vectorOf(ARR_TYPE, vals);
          }
          const width = shape.textLen ?? 128;
          const vals = Array.from({ length: len }, () =>
            rng() < shape.nullRate
              ? null
              : `k${String(int(500)).padStart(4, "0")}${"x".repeat(width)}`,
          );
          return vectorOf(TEXT, vals);
        };
        try {
          for (let at = 0; at < shape.rowsN; at += shape.batchSize) {
            const len = Math.min(shape.batchSize, shape.rowsN - at);
            const batch: Batch = {
              length: len,
              selection: null,
              columns: shape.types.map((t, c) => makeCol(t, at, len, c)),
            };
            if (op.push(batch) === "blocked") await op.ready();
            await op.reclaim();
            grab();
          }
          await op.finish();
          await op.closed;
          expect(rowsOut).toBe(shape.rowsN);
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          for (const o of others) o.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }

      // End-to-end SQL check: 1,500 rows of two 3,000-digit NUMERIC columns at 29 MB cap.
      if (seed === 9101) {
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: 29 << 20,
        });
        try {
          const expr = (p: string) =>
            `(repeat('${p}', 2992) || lpad(((g::bigint * 7919) % 1000003)::text, 8, '0'))::numeric`;
          const res = (
            await db.query(
              `SELECT count(*)::int c FROM (SELECT g, ${expr("7")} a, ${expr("8")} b FROM generate_series(1, 1500) t(g) ORDER BY a, g LIMIT 1000000) q WHERE length(a::text) + length(b::text) > 0`,
            )
          ).rows();
          expect(Number(res[0]?.c)).toBe(1500);
        } finally {
          await db.close();
        }
      }
      reach.reach("unified page budget across types, column counts, and value sizes");
    },
    180_000,
  );

  it.each(seedsFor("sort-runs-output-batches", [9301, 9403]))(
    "spilled sorts emit full-sized output batches across types and widths, recount mid-stage pageHeld, and finish wide WITH TIES (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rng = mulberry32(seed);
      const int = (bound: number) => Math.floor(rng() * bound);
      const BYTES_TYPE: PhysicalType = { kind: "bytes" };

      // 1. Output batch-count law over TEXT (40 B..4 KB), BYTES, INT, mixed, and wide NUMERIC:
      //    Emitter must never degrade to 1-row output batches once a varlen arena grows past
      //    64 KiB, and live wide-decimal tracking must reset on flush so wide NUMERIC batches too.
      interface OutShape {
        readonly label: string;
        readonly types: readonly PhysicalType[];
        readonly rowsN: number;
        readonly maxBatches: number;
        readonly minBatches?: number;
        readonly freeMb: number;
        readonly textWidth?: number;
        readonly wideDigits?: number;
      }
      const outShapes: readonly OutShape[] = [
        {
          label: "text-40B",
          types: [INT, INT, TEXT],
          rowsN: 6_000,
          maxBatches: 16,
          freeMb: 2,
          textWidth: 40,
        },
        {
          label: "text-512B",
          types: [INT, INT, TEXT],
          rowsN: 3_000,
          maxBatches: 16,
          freeMb: 2,
          textWidth: 512,
        },
        {
          label: "text-4KB",
          types: [INT, INT, TEXT],
          rowsN: 800,
          maxBatches: 16,
          freeMb: 2,
          textWidth: 4_000,
        },
        {
          label: "bytes-256B",
          types: [INT, INT, BYTES_TYPE],
          rowsN: 3_000,
          maxBatches: 16,
          freeMb: 2,
          textWidth: 256,
        },
        {
          label: "mixed-text-num",
          types: [INT, INT, TEXT, DBL, ANYNUM, TEXT],
          rowsN: 4_000,
          maxBatches: 16,
          freeMb: 2,
          textWidth: 32,
        },
        {
          label: "wide-numeric-200d",
          types: [INT, ANYNUM],
          rowsN: 3_000,
          minBatches: 4,
          maxBatches: 40,
          freeMb: 2,
          wideDigits: 200,
        },
      ];
      for (const shape of outShapes) {
        const min = sortMinimumBytes(shape.types);
        const slack = shape.freeMb << 20;
        const cap = sortGovernorCap(min, slack);
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: shape.label,
          minimumBytes: min,
          spillable: true,
        });
        const rest = governor.capBytes - governor.reserveBytes - governor.usedBytes - slack;
        const other =
          rest > 0
            ? governor.tryAdmit({ label: "other", minimumBytes: rest, spillable: false })
            : null;
        const spill = new MemorySpillService();
        let rowsOut = 0;
        let batchesOut = 0;
        let prevKey: number | bigint | null = null;
        const op = new SortOperator(
          { types: shape.types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 570 },
          {
            push(b) {
              batchesOut++;
              rowsOut += b.length;
              const kCol = b.columns[1];
              if (kCol?.form === "flat" && kCol.data.layout === "i32") {
                for (let i = 0; i < b.length; i++) {
                  const v = kCol.data.values[i] ?? 0;
                  if (prevKey !== null && v < (prevKey as number)) throw new Error("out of order");
                  prevKey = v;
                }
              } else if (
                kCol?.form === "flat" &&
                kCol.data.layout === "decimal" &&
                kCol.data.coefficients.repr === "wide"
              ) {
                for (let i = 0; i < b.length; i++) {
                  const v = kCol.data.coefficients.values[i] ?? 0n;
                  if (prevKey !== null && v < (prevKey as bigint)) throw new Error("out of order");
                  prevKey = v;
                }
              }
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        const baseWide =
          shape.wideDigits !== undefined
            ? BigInt("9".repeat(shape.wideDigits - 8)) * 100_000_000n
            : 0n;
        try {
          for (let at = 0; at < shape.rowsN; at += 512) {
            const len = Math.min(512, shape.rowsN - at);
            const batch: Batch = {
              length: len,
              selection: null,
              columns: shape.types.map((t, c): Vector => {
                if (c === 0)
                  return vectorOf(
                    INT,
                    Array.from({ length: len }, (_, i) => at + i),
                  );
                if (t.kind === "int32")
                  return vectorOf(
                    INT,
                    Array.from({ length: len }, () => int(1_000_000)),
                  );
                if (t.kind === "float64")
                  return vectorOf(
                    DBL,
                    Array.from({ length: len }, () => rng()),
                  );
                if (t.kind === "decimal") {
                  if (shape.wideDigits !== undefined) {
                    return {
                      form: "flat",
                      type: t,
                      length: len,
                      validity: null,
                      data: {
                        layout: "decimal",
                        scale: null,
                        scales: new Uint16Array(len),
                        coefficients: {
                          repr: "wide",
                          values: Array.from(
                            { length: len },
                            () => baseWide + BigInt(int(99_999_999)),
                          ),
                        },
                        specials: null,
                      },
                    };
                  }
                  return vectorOf(
                    ANYNUM,
                    Array.from({ length: len }, () => BigInt(int(1_000_000))),
                  );
                }
                const w = shape.textWidth ?? 32;
                const fill = "a".repeat(Math.max(0, w - 8));
                return vectorOf(
                  t,
                  Array.from(
                    { length: len },
                    () => `${String(int(99_999_999)).padStart(8, "0")}${fill}`,
                  ),
                );
              }),
            };
            if (op.push(batch) === "blocked") await op.ready();
            // Force multi-run spill so Emitter always runs its external-merge output path.
            if (at === 512 || at === 1536) await op.reclaim();
          }
          await op.finish();
          await op.closed;
          expect(rowsOut).toBe(shape.rowsN);
          expect(op.profile.runs).toBeGreaterThanOrEqual(2);
          expect(batchesOut, `${shape.label} output batches`).toBeLessThanOrEqual(shape.maxBatches);
          if (shape.minBatches !== undefined) {
            expect(batchesOut, `${shape.label} wide-decimal min batches`).toBeGreaterThanOrEqual(
              shape.minBatches,
            );
          }
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          other?.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }
      reach.reach("spilled output batches stay full-sized across types and widths");

      // 2. Deterministic test for `mergeNarrowBatch` mid-stage `pageHeld` recount (kills X7):
      //    Within each contiguous 6-row group: rows 0..2 have 24 KB TEXT + 16 KB wide NUMERIC
      //    (3 * 40 KB = 120 KB <= 128 KB pageBudget, but 3 * 24 KB = 72 KB > 64 KiB targetBytes,
      //    so `io.stage` flushes rows 0..1 and leaves row 2 staged); rows 3..5 have 100 B TEXT +
      //    36 KB wide NUMERIC. Without recounting row 2's 40 KB into `pageHeld`, rows 3..5 all fit
      //    under 128 KB and pack 4 rows = ~148 KB into one page, violating `SPILL_PAGE_HELD_BUDGET`.
      {
        const types: PhysicalType[] = [INT, TEXT, ANYNUM];
        const min = sortMinimumBytes(types);
        const cap = sortGovernorCap(min, 0);
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: "mid-stage-recount",
          minimumBytes: min,
          spillable: true,
        });
        const rest = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const other =
          rest > 0
            ? governor.tryAdmit({ label: "other", minimumBytes: rest, spillable: false })
            : null;
        const spill = new MemorySpillService();
        let maxMultiRowPageHeld = 0;
        let sawMultiRowMerged = false;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
        const origEncode = PageWriter.prototype.encode;
        const encodeSpy = vi.spyOn(PageWriter.prototype, "encode").mockImplementation(function (
          this: PageWriter,
          header,
          columns,
          rows,
        ) {
          const page = origEncode.call(this, header, columns, rows);
          if (page !== null && rows > 1) {
            const held = page.length + this.lastWideBytes;
            if (held > maxMultiRowPageHeld) maxMultiRowPageHeld = held;
            if (header.run >= 30) sawMultiRowMerged = true;
          }
          return page;
        });
        const big16k = 1n << 65_000n; // ~8 KB encoded + ~8 KB decoded = ~16 KB held
        const big36k = 1n << 147_000n; // ~18 KB encoded + ~18 KB decoded = ~36 KB held
        const txt24k = "t".repeat(24_000);
        const txt100 = "s".repeat(100);
        const runsToMake = 36;
        const rowsN = runsToMake * 6;
        let rowsOut = 0;
        const op = new SortOperator(
          { types, keys: [asc(0)], limit: null, offset: 0, withTies: false },
          { grant, spill, queryId: 571 },
          {
            push(b) {
              rowsOut += b.length;
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        try {
          for (let runIdx = 0; runIdx < runsToMake; runIdx++) {
            const base = (runsToMake - 1 - runIdx) * 6;
            const batch: Batch = {
              length: 6,
              selection: null,
              columns: [
                vectorOf(
                  INT,
                  Array.from({ length: 6 }, (_, j) => base + j),
                ),
                vectorOf(
                  TEXT,
                  Array.from({ length: 6 }, (_, j) => (j < 3 ? txt24k : txt100)),
                ),
                {
                  form: "flat",
                  type: ANYNUM,
                  length: 6,
                  validity: null,
                  data: {
                    layout: "decimal",
                    scale: null,
                    scales: new Uint16Array(6),
                    coefficients: {
                      repr: "wide",
                      values: Array.from({ length: 6 }, (_, j) =>
                        j < 3 ? big16k + BigInt(base + j) : big36k + BigInt(base + j),
                      ),
                    },
                    specials: null,
                  },
                },
              ],
            };
            if (op.push(batch) === "blocked") await op.ready();
            await op.reclaim();
          }
          await op.finish();
          await op.closed;
          expect(rowsOut).toBe(rowsN);
          expect(op.profile.mergePasses).toBeGreaterThanOrEqual(2);
          expect(sawMultiRowMerged).toBe(true);
          expect(maxMultiRowPageHeld).toBeLessThanOrEqual(128 * 1024 + 4096);
        } finally {
          encodeSpy.mockRestore();
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          other?.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }
      reach.reach("mergeNarrowBatch recounts pageHeld after mid-stage flush");

      // 3. `WITH TIES` wide text + NUMERIC with 0 free memory (`seed 830114` class): omitting the
      //    redundant normalized BYTES spill key keeps workspace well inside the 1 MiB loan.
      {
        const types: PhysicalType[] = [INT, TEXT, ANYNUM, ANYNUM, ANYNUM, ANYNUM];
        const min = sortMinimumBytes(types);
        const cap = sortGovernorCap(min, 0);
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: "ties-wide-text",
          minimumBytes: min,
          spillable: true,
        });
        const rest = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const other =
          rest > 0
            ? governor.tryAdmit({ label: "other", minimumBytes: rest, spillable: false })
            : null;
        const spill = new MemorySpillService();
        const widePad = "w".repeat(250_000);
        const rowsN = 120;
        const limit = 25;
        let rowsOut = 0;
        let prevKey: string | null = null;
        const op = new SortOperator(
          {
            types,
            keys: [{ column: 1, direction: "desc", nulls: "last", collation: null }],
            limit,
            offset: 0,
            withTies: true,
          },
          { grant, spill, queryId: 572 },
          {
            push(b) {
              const col = b.columns[1];
              if (col?.form === "flat" && col.data.layout === "varlen") {
                const dec = new TextDecoder();
                for (let i = 0; i < b.length; i++) {
                  const s = dec.decode(
                    col.data.bytes.subarray(col.data.offsets[i] ?? 0, col.data.offsets[i + 1] ?? 0),
                  );
                  if (prevKey !== null && s > prevKey) throw new Error("desc out of order");
                  prevKey = s;
                }
              }
              rowsOut += b.length;
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        try {
          // 12 distinct keys, 10 rows each -> limit 25 with ties MUST emit exactly 30 rows!
          for (let at = 0; at < rowsN; at += 20) {
            const len = Math.min(20, rowsN - at);
            const batch: Batch = {
              length: len,
              selection: null,
              columns: [
                vectorOf(
                  INT,
                  Array.from({ length: len }, (_, i) => at + i),
                ),
                vectorOf(
                  TEXT,
                  Array.from({ length: len }, (_, i) => {
                    const g = (at + i) % 12;
                    return g === 11 ? `k11_${widePad}` : `k${String(g).padStart(2, "0")}_short`;
                  }),
                ),
                ...Array.from({ length: 4 }, () =>
                  vectorOf(
                    ANYNUM,
                    Array.from({ length: len }, () => BigInt(int(1_000_000))),
                  ),
                ),
              ],
            };
            if (op.push(batch) === "blocked") await op.ready();
            await op.reclaim();
          }
          await op.finish();
          await op.closed;
          expect(rowsOut).toBe(30);
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          other?.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }
      reach.reach("with-ties wide text sort omits spill key and finishes");

      // 4. Multi-column text `ORDER BY` and `WITH TIES` (8, 20, 32 text columns) with ALL other
      //    governor memory held (including every byte released by `reclaim()`): kills Cause 1
      //    (ignoring live output text payload steals cursor room and triggers a second progress
      //    loan on max-fan-in merges) and Cause 2 (`HeldRow.hold` losing its prepaid step mid-row
      //    when column 0 grows and frees its old buffer before columns 1..31 allocate).
      for (const spec of [
        {
          textCols: 8,
          withTies: true,
          rowsN: 1_200,
          batchRows: 64,
          distinctKeys: 400,
          limit: 599,
          wantRows: 600,
          baseW: 100,
          modW: 200,
        },
        {
          textCols: 20,
          withTies: false,
          rowsN: 3_000,
          batchRows: 64,
          distinctKeys: 3_000,
          limit: null,
          wantRows: 3_000,
          baseW: 0,
          modW: 400,
        },
        {
          textCols: 32,
          withTies: true,
          rowsN: 3_000,
          batchRows: 64,
          distinctKeys: 1_000,
          limit: 1_499,
          wantRows: 1_500,
          baseW: 0,
          modW: 200,
        },
      ]) {
        const { textCols, withTies, rowsN, batchRows, distinctKeys, limit, wantRows, baseW, modW } =
          spec;
        const types: PhysicalType[] = [INT, ...Array.from({ length: textCols }, () => TEXT), INT];
        const keyCol = textCols + 1;
        const min = sortMinimumBytes(types);
        const cap = sortGovernorCap(min, 0);
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: `multi-text-${String(textCols)}-${withTies ? "ties" : "sort"}`,
          minimumBytes: min,
          spillable: true,
        });
        const held: Array<{ close(): void }> = [];
        const fill = () => {
          const f = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (f > 0) {
            const g = governor.tryAdmit({ label: "other", minimumBytes: f, spillable: false });
            if (g !== null) held.push(g);
          }
        };
        fill();
        const spill = new MemorySpillService();
        let rowsOut = 0;
        let batchesOut = 0;
        let prevKey = -Infinity;
        let textLenSum = 0;
        const op = new SortOperator(
          { types, keys: [asc(keyCol)], limit, offset: 0, withTies },
          { grant, spill, queryId: 573 + textCols + (withTies ? 100 : 0) },
          {
            push(b) {
              batchesOut++;
              const kc = b.columns[keyCol];
              if (kc?.form === "flat" && kc.data.layout === "i32") {
                for (let i = 0; i < b.length; i++) {
                  const k = kc.data.values[i] ?? 0;
                  if (k < prevKey)
                    throw new Error(`key out of order: ${String(k)} < ${String(prevKey)}`);
                  prevKey = k;
                }
              }
              for (let c = 1; c <= textCols; c++) {
                const tc = b.columns[c];
                if (tc?.form === "flat" && tc.data.layout === "varlen") {
                  textLenSum += (tc.data.offsets[b.length] ?? 0) - (tc.data.offsets[0] ?? 0);
                }
              }
              rowsOut += b.length;
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        try {
          let expectedTextSum = 0;
          const expectedRowLens = new Int32Array(rowsN);
          const expectedKeys = new Int32Array(rowsN);
          for (let at = 0; at < rowsN; at += batchRows) {
            const len = Math.min(batchRows, rowsN - at);
            const keysBatch = Array.from(
              { length: len },
              (_, i) => ((at + i) * 7919) % distinctKeys,
            );
            const cols: Vector[] = [
              vectorOf(
                INT,
                Array.from({ length: len }, (_, i) => at + i),
              ),
            ];
            for (let c = 0; c < textCols; c++) {
              cols.push(
                vectorOf(
                  TEXT,
                  Array.from({ length: len }, (_, i) => {
                    const g = at + i;
                    const w = baseW + ((g * (c + 3)) % modW);
                    expectedRowLens[g] = (expectedRowLens[g] ?? 0) + w;
                    return String.fromCharCode(97 + ((g + c) % 26)).repeat(w);
                  }),
                ),
              );
            }
            for (let i = 0; i < len; i++) expectedKeys[at + i] = keysBatch[i] ?? 0;
            cols.push(vectorOf(INT, keysBatch));
            if (op.push({ length: len, selection: null, columns: cols }) === "blocked") {
              await op.ready();
            }
            await op.reclaim();
            fill();
          }
          await op.finish();
          await op.closed;
          const keyCutoff = withTies ? Math.ceil((limit ?? 0) / (rowsN / distinctKeys)) : Infinity;
          for (let g = 0; g < rowsN; g++) {
            if (!withTies || (expectedKeys[g] ?? 0) < keyCutoff) {
              expectedTextSum += expectedRowLens[g] ?? 0;
            }
          }
          expect(rowsOut, `cols=${String(textCols)} ties=${String(withTies)}`).toBe(wantRows);
          expect(textLenSum, `cols=${String(textCols)} ties=${String(withTies)} lenSum`).toBe(
            expectedTextSum,
          );
          expect(op.profile.runs).toBeGreaterThanOrEqual(2);
          // Multi-row output batches (never 1 row per batch).
          expect(batchesOut).toBeLessThanOrEqual(Math.ceil(wantRows / 2));
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          for (const g of held) g.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }
      reach.reach("multi-column text sort finishes under tight memory");

      // 4b. Direct `HeldRow.hold` step-pinning invariant:
      //     When `pool` has partial room (`chunkFixed + col0Grow <= pool.room < fullRowNeed`) and
      //     `grant` has 0 free bytes, `HeldRow.hold` calls `io.need(fullRowNeed)`. Without
      //     `pool.withStep`, growing column 0 from 64 B -> 512 B calls `pool.free(64)` while
      //     `pool.used <= pool.base`, triggering `pool.settle()` and repaying the step mid-row
      //     before columns 1..31 allocate (`MemoryAdmissionError: ... for a held row`).
      {
        const textCols = 32;
        const types: PhysicalType[] = [INT, ...Array.from({ length: textCols }, () => TEXT), INT];
        const poolBytes = 64 * 1024;
        const cap = sortGovernorCap(poolBytes, 0);
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: "held-row-withstep",
          minimumBytes: poolBytes,
          spillable: true,
        });
        const rest = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const other =
          rest > 0
            ? governor.tryAdmit({ label: "other", minimumBytes: rest, spillable: false })
            : null;
        const pool = new Pool(grant, poolBytes);
        // Leave exactly 16 KiB of room in `pool`: enough for `newChunk` + column 0's 512 B grow,
        // less than the ~22 KiB needed for all 32 columns of 400 B text.
        const ballast = poolBytes - 16 * 1024;
        expect(pool.allocate(ballast)).toBe(true);
        const held = new HeldRow({
          spillTypes: types,
          pool,
          spec: { types, keys: [asc(textCols + 1)] },
          mode: "keys",
          decodes: false,
          io: { need: (bytes) => pool.need(bytes, grant) },
        });
        try {
          const val = "x".repeat(400);
          const cols: Vector[] = [
            vectorOf(INT, [1]),
            ...Array.from({ length: textCols }, () => vectorOf(TEXT, [val])),
            vectorOf(INT, [7]),
          ];
          await held.hold(cols, 0);
          expect(held.empty).toBe(false);
          expect(pool.loans).toBe(1);
        } finally {
          held.close();
          pool.free(ballast);
          pool.close();
          grant.close();
          other?.close();
          expect(governor.usedBytes).toBe(0);
          expect(governor.loanedBytes).toBe(0);
        }
      }
      reach.reach("HeldRow.hold pins its step across multi-column varlen growth");

      // 5. Compare-mode `#operandLoan` early repay before spill-page staging: an ICU-collated
      //    sort starts in `ranks` mode, holds 80 repeated 1,602-byte rows (`TextSet` stays ~7 KB
      //    while decoding UTF-16 operands needs ~259 KB > 250 KB remaining in `grant`), then
      //    overflows `TextSet` with distinct 50 KB strings so `#toCompare()` fires before `store`
      //    spills. `#spillRun` MUST borrow `#operandLoan` and repay it before any spill page is
      //    written (`maxLoansDuringWrite === 0`, `maxConcurrentLoans === 1`).
      {
        const types: PhysicalType[] = [INT, TEXT];
        const min = sortMinimumBytes(types);
        const cap = sortGovernorCap(min, 0);
        const governor = new Governor(cap);
        const grant = await governor.admit({
          label: "icu-operand-loan",
          minimumBytes: min,
          spillable: true,
        });
        const rest = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const other =
          rest > 0
            ? governor.tryAdmit({ label: "other", minimumBytes: rest, spillable: false })
            : null;
        const spill = new MemorySpillService();
        let activeLoans = 0;
        let maxConcurrentLoans = 0;
        let maxLoansDuringWrite = 0;
        let totalBorrows = 0;
        const origBorrow = grant.borrow.bind(grant);
        grant.borrow = async (bytes, signal) => {
          totalBorrows++;
          activeLoans++;
          if (activeLoans > maxConcurrentLoans) maxConcurrentLoans = activeLoans;
          const loan = await origBorrow(bytes, signal);
          let repaid = false;
          return {
            bytes: loan.bytes,
            repay() {
              if (!repaid) {
                repaid = true;
                activeLoans--;
              }
              loan.repay();
            },
          };
        };
        const origCreate = spill.create.bind(spill);
        spill.create = async (queryId) => {
          const file = await origCreate(queryId);
          const origAppend = file.append.bind(file);
          file.append = (page) => {
            if (activeLoans > maxLoansDuringWrite) maxLoansDuringWrite = activeLoans;
            return origAppend(page);
          };
          return file;
        };
        const coll = new Intl.Collator("en-US");
        let rowsOut = 0;
        let prevKey: string | null = null;
        const op = new SortOperator(
          {
            types,
            keys: [{ column: 1, direction: "asc", nulls: "last", collation: "en-US-x-icu" }],
            limit: null,
            offset: 0,
            withTies: false,
          },
          { grant, spill, queryId: 579 },
          {
            push(b) {
              const tc = b.columns[1];
              if (tc?.form === "flat" && tc.data.layout === "varlen") {
                const dec = new TextDecoder();
                for (let i = 0; i < b.length; i++) {
                  const s = dec.decode(
                    tc.data.bytes.subarray(tc.data.offsets[i] ?? 0, tc.data.offsets[i + 1] ?? 0),
                  );
                  if (prevKey !== null && coll.compare(prevKey, s) > 0) {
                    throw new Error("ICU order violation");
                  }
                  prevKey = s;
                }
              }
              rowsOut += b.length;
              return "ready";
            },
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          },
        );
        try {
          const repeated = Array.from(
            { length: 4 },
            (_, g) => `${["a", "B", "\u00e9", "z"][g] ?? "a"}_${"x".repeat(1_600)}`,
          );
          let id = 0;
          for (let at = 0; at < 80; at += 8) {
            const len = 8;
            const batch: Batch = {
              length: len,
              selection: null,
              columns: [
                vectorOf(
                  INT,
                  Array.from({ length: len }, () => id++),
                ),
                vectorOf(
                  TEXT,
                  Array.from({ length: len }, (_, i) => repeated[(at + i) % 4] ?? ""),
                ),
              ],
            };
            if (op.push(batch) === "blocked") await op.ready();
          }
          expect(op.profile.mode).toBe("ranks");
          expect(op.profile.runs).toBe(0);
          // Overflow `TextSet` with distinct 50 KB strings so `#toCompare()` fires before
          // `store` spills; `#spillRun` borrows `#operandLoan` and repays it before writing.
          const dpad = "d".repeat(50_000);
          const overflowBatch: Batch = {
            length: 6,
            selection: null,
            columns: [
              vectorOf(
                INT,
                Array.from({ length: 6 }, () => id++),
              ),
              vectorOf(
                TEXT,
                Array.from({ length: 6 }, (_, i) => `a${String(i)}_${dpad}`),
              ),
            ],
          };
          if (op.push(overflowBatch) === "blocked") await op.ready();
          await op.finish();
          await op.closed;
          expect(rowsOut).toBe(id);
          expect(op.profile.mode).toBe("compare");
          expect(totalBorrows).toBeGreaterThanOrEqual(1);
          expect(maxConcurrentLoans).toBe(1);
          expect(maxLoansDuringWrite).toBe(0);
          expect(activeLoans).toBe(0);
        } finally {
          op.abort(new Error("cleanup"));
          await op.closed;
          grant.close();
          other?.close();
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        }
      }
      reach.reach("compare-mode operand loan repays before spill-page staging");
    },
    180_000,
  );
});

describe("window 1-row batching, charged reconstruction, GroupValues compaction, slices, and 53200/cancel", () => {
  it.each(seedsFor("sort-runs-window-single-row", [5107, 6211]))(
    "matches PGlite and sortPath=sort on >2048 text-partitioned 1-row runs, following-only frames, lag/lead 0, and BIGINT avg (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rng = mulberry32(seed);

      // 1. Direct WindowOperator comparison (`sortPath: "grouped"` vs `sortPath: "sort"`):
      //    - Text partition column with 2,600 consecutive 1-row partitions AFTER 5 multi-row
      //      partitions (so `p > 2048` and `p !== batchStart`), proving `singleRowPartitions >= 2600`
      //      and exercising charged `reconstructColumn`.
      //    - `lag(v, 0)` and `lead(v, 0)` on 1-row partitions (must return `v`, never NULL).
      //    - Following-only frame (`ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING`) must NOT take the
      //      single-row fast path (`singleRowPartitions === 0`) and must return NULL / 0.
      {
        const types: readonly PhysicalType[] = [INT, TEXT, INT, INT, BIG];
        const rows: Row[] = [];
        let id = 0;
        // 5 multi-row partitions with lexicographically smallest text keys so they come first.
        for (let g = 0; g < 5; g++) {
          for (let j = 0; j < 3; j++) {
            rows.push([
              id++,
              `a_multi_${String(g)}`,
              j,
              g * 10 + j,
              9_007_199_254_740_993n + BigInt(g * 10 + j),
            ]);
          }
        }
        // 2,600 unique text-partitioned 1-row partitions (> BATCH_ROWS = 2,048) plus 1 NULL
        // text-partitioned 1-row partition (catches NULL partition rebuilt as dictionary code 0).
        for (let i = 0; i < 2_600; i++) {
          const bigVal =
            i % 3 === 0
              ? 9_007_199_254_740_995n + BigInt(i)
              : i % 3 === 1
                ? -9_007_199_254_740_997n - BigInt(i)
                : BigInt((i % 500) - 250);
          rows.push([
            id++,
            `z_one_${String(i).padStart(5, "0")}`,
            Math.floor(rng() * 10_000),
            i % 7 === 0 ? null : ((i * 13) % 500) - 250,
            i % 11 === 0 ? null : bigVal,
          ]);
        }
        rows.push([id, null, 42, 77, 9_007_199_254_740_999n]);
        const runPair = async (
          functions: WindowSpec["functions"],
          expectSingleRow: boolean,
        ): Promise<{ groupedRows: Row[]; sortRows: Row[]; singleRowPartitions: number }> => {
          const runOne = async (sortPath: "grouped" | "sort") => {
            const spec: WindowSpec = {
              types,
              partitionBy: [1],
              orderBy: [asc(2)],
              functions,
              sortPath,
            };
            const governor = new Governor(64 << 20);
            const grant = await governor.admit({
              label: `w-${sortPath}`,
              minimumBytes: windowMinimumBytes(types, functions.length),
              spillable: true,
            });
            const spill = new MemorySpillService();
            const sink = new CollectSink();
            const op = new WindowOperator(spec, { grant, spill, queryId: 601 }, sink);
            try {
              await drive(new ArraySource(batchesOf(types, rows, { batchRows: 512 })), op);
              await op.closed;
              return { rows: sink.rows, singleRowPartitions: op.profile.singleRowPartitions };
            } finally {
              op.abort(new Error("cleanup"));
              await op.closed;
              grant.close();
              expect(governor.usedBytes).toBe(0);
              expect(spill.bytesInUse).toBe(0);
            }
          };
          const g = await runOne("grouped");
          const s = await runOne("sort");
          expect(g.rows).toEqual(s.rows);
          if (expectSingleRow) expect(g.singleRowPartitions).toBeGreaterThanOrEqual(2_600);
          else expect(g.singleRowPartitions).toBe(0);
          return {
            groupedRows: g.rows,
            sortRows: s.rows,
            singleRowPartitions: g.singleRowPartitions,
          };
        };

        // Case A: fast path active — text partition key past 2,048 rows, NULL text partition,
        // lag(0), lead(0), BIGINT avg, and int32/int64 SUM -> NUMERIC.
        const resFast = await runPair(
          [
            { fn: "row_number", arg: null, frame: null, type: BIG },
            { fn: "lag", arg: 3, amount: 0, frame: null, type: INT },
            { fn: "lead", arg: 3, amount: 0, frame: null, type: INT },
            { fn: "avg", arg: 4, frame: null, type: ANYNUM },
            { fn: "sum", arg: 3, frame: null, type: ANYNUM },
            { fn: "sum", arg: 4, frame: null, type: ANYNUM },
          ],
          true,
        );
        // Verify row past 2,048 has the exact right reconstructed text partition key AND lag(0)/lead(0),
        // and the final row is the NULL text partition (not dictionary entry 0).
        const lateRow = resFast.groupedRows[15 + 2_300];
        expect(lateRow?.[1]).toBe(`z_one_${String(2_300).padStart(5, "0")}`);
        expect(lateRow?.[6]).toBe(lateRow?.[3]);
        expect(lateRow?.[7]).toBe(lateRow?.[3]);
        const lastRow = resFast.groupedRows[resFast.groupedRows.length - 1];
        expect(lastRow?.[1]).toBeNull();
        expect(lastRow?.[3]).toBe(77);
        reach.reach("single-row window partition batch");
        reach.reach("single-row window text run past batch boundary");
        reach.reach("single-row window null text partition reconstructed");

        // Case B: following-only frame MUST NOT take the fast path (`singleRowPartitions === 0`).
        const resFollow = await runPair(
          [
            {
              fn: "sum",
              arg: 3,
              frame: {
                unit: "rows",
                start: { kind: "following", offset: 1 },
                end: { kind: "following", offset: 2 },
                exclude: "no-others",
              },
              type: BIG,
            },
            {
              fn: "count",
              arg: 3,
              frame: {
                unit: "rows",
                start: { kind: "following", offset: 1 },
                end: { kind: "unbounded-following", offset: null },
                exclude: "no-others",
              },
              type: BIG,
            },
          ],
          false,
        );
        // Every 1-row partition has an empty following-only frame: sum = null, count = 0.
        const followRow = resFollow.groupedRows[15 + 100];
        expect(followRow?.[5]).toBeNull();
        expect(followRow?.[6]).toBe(0n);
        reach.reach("single-row window following-only frame and zero offset");
      }

      // 2. Full SQL parity with PGlite over >2,048 text-partitioned 1-row partitions, mixed
      //    partitions, following-only frames, lag/lead(0), signed -0.0, and wide BIGINT avg.
      const be = new MemoryBackend();
      const db = await MinnowDatabase.open({ backend: be, memoryLimitBytes: 64 << 20 });
      try {
        const ddl =
          "CREATE TABLE wmix (id INT PRIMARY KEY, p TEXT, o INT, v INT, b BIGINT, f DOUBLE PRECISION, t TEXT)";
        await pg.exec("DROP TABLE IF EXISTS wmix; " + ddl);
        await db.execute(ddl);

        const tuples: string[] = [];
        let id = 1;
        for (let g = 0; g < 10; g++) {
          const p = `'a_m_${String(g)}'`;
          for (let j = 0; j < 3; j++) {
            const v = j === 1 ? "NULL" : String(g * 10 + j);
            const b = String(9_007_199_254_740_993n + BigInt(g * 10 + j));
            tuples.push(
              `(${String(id++)},${p},${String(j)},${v},${b},${String(j * 1.5)},'m${String(g)}_${String(j)}')`,
            );
          }
        }
        for (let i = 0; i < 2_300; i++) {
          const p = `'z_${String(i).padStart(5, "0")}'`;
          const o = Math.floor(rng() * 10_000);
          const v = i % 7 === 0 ? "NULL" : String(((i * 13) % 500) - 250);
          const b =
            i % 11 === 0
              ? "NULL"
              : i % 3 === 0
                ? String(9_007_199_254_740_995n + BigInt(i))
                : String(((i * 29) % 500) - 250);
          const f =
            i % 11 === 0
              ? "NULL"
              : i % 13 === 0
                ? "'-0'::double precision"
                : String(((i * 17) % 100) / 4);
          const t = i % 9 === 0 ? "NULL" : `'s${String(i)}'`;
          tuples.push(`(${String(id++)},${p},${String(o)},${v},${b},${f},${t})`);
        }
        tuples.push(`(${String(id++)},NULL,5,77,9007199254740999,1.25,'nullpart')`);
        const ins = `INSERT INTO wmix VALUES ${tuples.join(",")}`;
        await pg.exec(ins);
        await db.execute(ins);

        const sql = `
          SELECT id, p,
            row_number() OVER (PARTITION BY p ORDER BY o) AS rn,
            rank() OVER (PARTITION BY p ORDER BY o) AS rk,
            dense_rank() OVER (PARTITION BY p ORDER BY o) AS drk,
            percent_rank() OVER (PARTITION BY p ORDER BY o) AS prk,
            cume_dist() OVER (PARTITION BY p ORDER BY o) AS cd,
            ntile(3) OVER (PARTITION BY p ORDER BY o) AS nt,
            lag(v) OVER (PARTITION BY p ORDER BY o) AS lg,
            lag(v, 0) OVER (PARTITION BY p ORDER BY o) AS lg0,
            lead(v, 0) OVER (PARTITION BY p ORDER BY o) AS ld0,
            lead(v, 1, -999) OVER (PARTITION BY p ORDER BY o) AS ld,
            count(*) OVER (PARTITION BY p) AS cstar,
            count(v) OVER (PARTITION BY p) AS cv,
            sum(v) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS sv,
            sum(b) OVER (PARTITION BY p)::text AS sb,
            sum(v) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS sfol,
            avg(v) OVER (PARTITION BY p)::text AS av,
            avg(b) OVER (PARTITION BY p)::text AS ab,
            avg(f) OVER (PARTITION BY p)::text AS af,
            sum(f) OVER (PARTITION BY p)::text AS sf,
            min(v) OVER (PARTITION BY p) AS mv,
            max(f) OVER (PARTITION BY p) AS mf,
            first_value(t) OVER (PARTITION BY p ORDER BY o) AS fv,
            nth_value(t, 2) OVER (PARTITION BY p ORDER BY o) AS nv2
          FROM wmix
          ORDER BY id
        `;
        const pgRows = (await pg.query(sql)).rows;
        const mnRows = (await db.query(sql)).rows();
        expect(mnRows).toHaveLength(pgRows.length);
        for (let i = 0; i < pgRows.length; i++) {
          const a = mnRows[i] as Record<string, unknown>;
          const b = pgRows[i] as Record<string, unknown>;
          expect(Number(a.id)).toBe(Number(b.id));
          expect(a.p).toBe(b.p);
          expect(Number(a.rn)).toBe(Number(b.rn));
          expect(Number(a.rk)).toBe(Number(b.rk));
          expect(Number(a.drk)).toBe(Number(b.drk));
          expect(Number(a.prk)).toBe(Number(b.prk));
          expect(Number(a.cd)).toBe(Number(b.cd));
          expect(Number(a.nt)).toBe(Number(b.nt));
          expect(a.lg === null ? null : Number(a.lg)).toBe(b.lg === null ? null : Number(b.lg));
          expect(a.lg0 === null ? null : Number(a.lg0)).toBe(b.lg0 === null ? null : Number(b.lg0));
          expect(a.ld0 === null ? null : Number(a.ld0)).toBe(b.ld0 === null ? null : Number(b.ld0));
          expect(a.ld === null ? null : Number(a.ld)).toBe(b.ld === null ? null : Number(b.ld));
          expect(Number(a.cstar)).toBe(Number(b.cstar));
          expect(Number(a.cv)).toBe(Number(b.cv));
          expect(a.sv === null ? null : Number(a.sv)).toBe(b.sv === null ? null : Number(b.sv));
          expect(a.sb).toBe(b.sb);
          expect(a.sfol === null ? null : Number(a.sfol)).toBe(
            b.sfol === null ? null : Number(b.sfol),
          );
          expect(a.av).toBe(b.av);
          expect(a.ab).toBe(b.ab);
          expect(a.af).toBe(b.af);
          expect(a.sf).toBe(b.sf);
          expect(a.mv === null ? null : Number(a.mv)).toBe(b.mv === null ? null : Number(b.mv));
          expect(a.mf === null ? null : Number(a.mf)).toBe(b.mf === null ? null : Number(b.mf));
          expect(a.fv).toBe(b.fv);
          expect(a.nv2).toBe(b.nv2);
        }
        reach.reach("pglite exact order and window results");
      } finally {
        await db.close();
      }
    },
    90_000,
  );

  it("GroupedRows.releaseTracking frees non-skipped partition metadata immediately", () => {
    reach.beginHistory();
    let allocated = 0;
    const charge = {
      allocate(bytes: number) {
        allocated += bytes;
        return true;
      },
      free(bytes: number) {
        allocated -= bytes;
      },
    };
    const types: readonly PhysicalType[] = [INT, INT, TEXT];
    const grouped = new GroupedRows(types, [0], [asc(1)], charge, true);
    const rows: Row[] = Array.from({ length: 4_000 }, (_, i) => [i, 4_000 - i, `v${String(i)}`]);
    for (const batch of batchesOf(types, rows, { batchRows: 512 })) {
      expect(grouped.add(batch)).toBe(true);
    }
    const before = allocated;
    grouped.releaseTracking();
    const after = allocated;
    // Releasing `#parts` (4,000 * 64B = 256 KiB) + `#arrays` (~52 KiB) returns > 250 KiB before
    // chunks move to SortOperator.
    expect(before - after).toBeGreaterThan(250 * 1024);
    grouped.close();
    expect(allocated).toBe(0);
    reach.reach("window fallback releases grouped metadata early");
  });

  it("GroupValues bulk-copies when <= 50% is dead and compacts when > 50% or tight", () => {
    reach.beginHistory();
    let allocated = 0;
    let peak = 0;
    const charge = {
      allocate(bytes: number) {
        allocated += bytes;
        if (allocated > peak) peak = allocated;
        return true;
      },
      free(bytes: number) {
        allocated -= bytes;
      },
    };
    const store = new GroupValues(TEXT, charge);
    const enc = new TextEncoder();
    const dec = new TextDecoder();
    const makeVec = (s: string) => {
      const b = enc.encode(s);
      return {
        form: "flat" as const,
        type: TEXT,
        length: 1,
        validity: null,
        data: { layout: "varlen" as const, bytes: b, offsets: Int32Array.of(0, b.length) },
      };
    };
    // 1. OOB guard (`this.#used + extra > nextSize`): arena starts at 1024; dead=400 <= 901/2,
    //    live+extra=1701 <= 2048=nextSize, used+extra=2101 > 2048 -> must compact.
    store.append(makeVec("x".repeat(400)), 0);
    store.append(makeVec("y".repeat(100)), 0);
    store.set(0, makeVec("z".repeat(401)), 0);
    store.append(makeVec("w".repeat(1200)), 0);
    expect(dec.decode(store.bytes(0))).toBe("z".repeat(401));
    expect(dec.decode(store.bytes(1))).toBe("y".repeat(100));
    expect(dec.decode(store.bytes(2))).toBe("w".repeat(1200));
    reach.reach("value store bulk growth under minor dead bytes");

    // 2. Compaction when > 50% dead during a doubling growth (`live + extra > 1024` doubles to
    //    2048, `used + extra = 1703 <= 2048`, `dead = 601 > 903 / 2`): compacting during the
    //    doubling copy brings `used` down to 1102 so a subsequent 900B append fits inside 2048
    //    without triggering another allocation/growth.
    store.close();
    expect(allocated).toBe(0);
    let allocCalls = 0;
    const countCharge = {
      allocate(bytes: number) {
        allocated += bytes;
        allocCalls++;
        if (allocated > peak) peak = allocated;
        return true;
      },
      free(bytes: number) {
        allocated -= bytes;
      },
    };
    peak = 0;
    const compactStore = new GroupValues(TEXT, countCharge);
    compactStore.append(makeVec("a".repeat(300)), 0);
    compactStore.set(0, makeVec("b".repeat(301)), 0);
    compactStore.set(0, makeVec("c".repeat(302)), 0);
    // dead=601, used=903, live=302. Appending 800B doubles 1024->2048 and compacts to used=1102.
    compactStore.append(makeVec("d".repeat(800)), 0);
    const allocsAfterDouble = allocCalls;
    // Appending 900B (1102 + 900 = 2002 <= 2048) must NOT allocate again!
    // Without `this.#dead > this.#used / 2`, used would be 1703 and 1703+900=2603 > 2048 -> extra alloc.
    compactStore.append(makeVec("e".repeat(900)), 0);
    expect(allocCalls).toBe(allocsAfterDouble);
    expect(dec.decode(compactStore.bytes(0))).toBe("c".repeat(302));
    expect(dec.decode(compactStore.bytes(1))).toBe("d".repeat(800));
    expect(dec.decode(compactStore.bytes(2))).toBe("e".repeat(900));
    compactStore.close();
    expect(allocated).toBe(0);
    reach.reach("group values arena compacts when over half dead");
  });

  it("radix sorts (msdSort, msdSort4, refineRuns), merge cursor opens, and text-partition windows yield deterministically", async () => {
    reach.beginHistory();
    const n = 70_000;
    const S = TUPLE_WORDS;

    // 1. Deterministic msdSort leaf-yield check (byte 1 in 0x30..0x39 so `(d & 63) === 63` is never true).
    {
      const tuples = new Uint32Array(n * S);
      const scratch = new Uint32Array(n * S);
      for (let i = 0; i < n; i++) {
        const bucket = i % 2500;
        const hiByte = Math.floor(bucket / 10);
        const loByte = 0x30 + (bucket % 10);
        const base = i * S;
        tuples[base] = ((hiByte << 24) | (loByte << 16) | ((n - i) & 0xffff)) >>> 0;
        tuples[base + PREFIX_WORDS] = i;
      }
      let yields = 0;
      const gen = msdSort(tuples, scratch, n, null, new Slice(0), new RadixScratch());
      while (!gen.next().done) yields++;
      // Histogram + scatter = 2 * ceil(70000 / 8192) = 18 + 1 end = 19; leaf loop adds 8 -> 27.
      expect(yields).toBeGreaterThanOrEqual(25);
    }

    // 2. Deterministic msdSort4 leaf-yield check (same invariant on 4-word tuples).
    {
      const S4 = 4;
      const tuples = new Uint32Array(n * S4);
      const scratch = new Uint32Array(n * S4);
      for (let i = 0; i < n; i++) {
        const bucket = i % 2500;
        const hiByte = Math.floor(bucket / 10);
        const loByte = 0x30 + (bucket % 10);
        const base = i * S4;
        tuples[base] = ((hiByte << 24) | (loByte << 16) | ((n - i) & 0xffff)) >>> 0;
        tuples[base + 3] = i;
      }
      let yields = 0;
      const gen = msdSort4(tuples, scratch, n, null, new Slice(0), new RadixScratch());
      while (!gen.next().done) yields++;
      expect(yields).toBeGreaterThanOrEqual(25);
    }

    // 3. Deterministic refineRuns slice yields on 20,000 equal-prefix rows: verify scan/copy-in
    //    yields BEFORE the first refine() call AND copy-out yields AFTER the last refine() call.
    {
      const m = 20_000;
      const tuples = new Uint32Array(m * S);
      const scratch = new Uint32Array(m * S);
      for (let i = 0; i < m; i++) {
        const base = i * S;
        // Identical 20-byte prefix so msdSort hands the entire range directly to `refineRuns`.
        tuples[base] = 0x41414141;
        tuples[base + 1] = 0x41414141;
        tuples[base + 2] = 0x41414141;
        tuples[base + 3] = 0x41414141;
        tuples[base + 4] = 0x41414141;
        tuples[base + PREFIX_WORDS] = m - 1 - i;
      }
      let yields = 0;
      let refineSeen = false;
      let yieldsBeforeFirstRefine = 0;
      let yieldsAtLastRefine = 0;
      const gen = msdSort(
        tuples,
        scratch,
        m,
        (a, b) => {
          if (!refineSeen) {
            refineSeen = true;
            yieldsBeforeFirstRefine = yields;
          }
          yieldsAtLastRefine = yields;
          return a - b;
        },
        new Slice(0),
        new RadixScratch(),
      );
      while (!gen.next().done) yields++;
      // histogram (3) + firstDifference (3) + refineRuns scan (2) + copy-in (2) = 10 before refine;
      // mergeSortJob tail (2) + refineRuns copy-out (2) + outer msdSort end (1) = 5 after refine.
      expect(yieldsBeforeFirstRefine).toBeGreaterThanOrEqual(10);
      expect(yields - yieldsAtLastRefine).toBeGreaterThanOrEqual(5);
    }

    // 4. Deterministic merge() cursor-open pacing: clock.due() is checked between consecutive
    //    initial page reads when opening runs in `merge()`.
    {
      const types: readonly PhysicalType[] = [INT, TEXT];
      const rows: Row[] = Array.from({ length: 8_000 }, (_, i) => [
        i,
        `${String((i * 7919) % 8_000).padStart(5, "0")}-${"q".repeat(300)}`,
      ]);
      const minimum = sortMinimumBytes(types);
      const governor = new Governor(sortGovernorCap(minimum, 0));
      const grant = await governor.admit({
        label: "cursor-pace",
        minimumBytes: minimum,
        spillable: true,
      });
      const filler = await governor.admit({
        label: "filler",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
        spillable: false,
      });
      let nowMs = 0;
      const clock = new TaskClock(() => {
        nowMs += 100;
        return nowMs;
      });
      const dueSpy = vi.spyOn(clock, "due");
      const spill = new MemorySpillService();
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
      const origRead = MemorySpillFile.prototype.read;
      let dueCallsAtOpenStart = 0;
      let dueCallsDuringRunOpens = 0;
      let readsDuringOpen = 0;
      const readSpy = vi
        .spyOn(MemorySpillFile.prototype, "read")
        .mockImplementation(async function (this: MemorySpillFile, ref) {
          if (readsDuringOpen === 0) dueCallsAtOpenStart = dueSpy.mock.calls.length;
          readsDuringOpen++;
          const out = await origRead.call(this, ref);
          if (readsDuringOpen <= 4) {
            dueCallsDuringRunOpens = dueSpy.mock.calls.length - dueCallsAtOpenStart;
          }
          return out;
        });
      const sink = new CollectSink();
      const op = new SortOperator(
        { types, keys: [asc(1), asc(0)], limit: null, offset: 0, withTies: false },
        { grant, spill, queryId: 302, clock },
        sink,
      );
      try {
        await drive(new ArraySource(batchesOf(types, rows, { batchRows: 256 })), op);
        await op.closed;
        expectExactSortedOrder(sink.rows, rows.length, (r) => String(r[1]));
        expect(op.profile.runs).toBeGreaterThan(4);
        // Each run cursor open in `merge()` calls `this.pace()` -> `clock.due()` before reading
        // page 0, so opening the first 4 runs makes >= 3 `clock.due()` checks between reads.
        expect(dueCallsDuringRunOpens).toBeGreaterThanOrEqual(3);
      } finally {
        readSpy.mockRestore();
        dueSpy.mockRestore();
        op.abort(new Error("cleanup"));
        await op.closed;
        grant.close();
        filler.close();
      }
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
    reach.reach("slice yield bound on multi-key and equal-prefix sort");

    // 5. T8 + Item 3: GroupedRows.sortJob slices text-partition ordering (`sortOrderJob`)
    //    deterministically AND orders all >2,048 partitions (including shared prefixes, UTF-8,
    //    empty string, embedded NUL, and NULL partition strictly last).
    {
      let allocated = 0;
      const charge = {
        allocate(bytes: number) {
          allocated += bytes;
          return true;
        },
        free(bytes: number) {
          allocated -= bytes;
        },
      };
      const types: readonly PhysicalType[] = [TEXT, INT];
      const grouped = new GroupedRows(types, [0], [asc(1)], charge, false);
      const count = 12_000;
      const keys: Array<string | null> = Array.from({ length: count }, (_, i) => {
        if (i === 5) return null;
        if (i === 17) return "";
        if (i === 19) return "a\0b";
        const k = (i * 7919) % count;
        const prefix = k % 3 === 0 ? "same-long-prefix-over-twenty-bytes-" : "p_";
        const suffix = k % 11 === 0 ? "\u{1F600}" : k % 13 === 0 ? "\uFFFD" : "";
        return `${prefix}${String(k).padStart(5, "0")}${suffix}`;
      });
      const rows: Row[] = keys.map((k, i) => [k, i]);
      for (const batch of batchesOf(types, rows, { batchRows: 512 })) {
        expect(grouped.add(batch)).toBe(true);
      }
      let yields = 0;
      const job = grouped.sortJob(new Slice(0));
      let step = job.next();
      while (!step.done) {
        yields++;
        step = job.next();
      }
      const order = step.value;
      expect(order).not.toBeNull();
      // Verify exact ascending UTF-8 byte order across ALL partitions and NULL partition LAST.
      if (order !== null) {
        const partCount = order.starts.length - 1;
        expect(partCount).toBe(count);
        const enc = new TextEncoder();
        const cmpBytes = (a: Uint8Array, b: Uint8Array): number => {
          const m = Math.min(a.length, b.length);
          for (let i = 0; i < m; i++) {
            const d = (a[i] ?? 0) - (b[i] ?? 0);
            if (d !== 0) return d;
          }
          return a.length - b.length;
        };
        let prevBytes: Uint8Array | null = null;
        for (let p = 0; p < partCount; p++) {
          const rowId = order.ids[order.starts[p] ?? 0] ?? 0;
          const val = keys[rowId] ?? null;
          if (p === partCount - 1) {
            expect(val).toBeNull();
          } else {
            expect(val).not.toBeNull();
            const curBytes = enc.encode(val ?? "");
            if (prevBytes !== null) expect(cmpBytes(prevBytes, curBytes)).toBeLessThan(0);
            prevBytes = curBytes;
          }
        }
      }
      // 12,000 text partitions sorted via sliced MSD radix yields many times on Slice(0).
      expect(yields).toBeGreaterThan(50);
      grouped.close();
      expect(allocated).toBe(0);
      reach.reach("window text partition order sliced");
    }

    // 6. Strict-prefix and extending-prefix radix key clamping:
    //    (a) Strict-prefix keys where shorter keys follow longer ones inside a radix-splitting
    //        group (kills omitting `if (avail < common) common = avail;`).
    //    (b) Extending prefix chains (`repeat('a', g)`, leading spaces, `node/node/...`) fall
    //        back to O(N log N) merge sort and match exact UTF-8 byte order.
    //    (c) Long shared prefixes (1,000 keys < 2,048 rows, each 20 KB prefix) yield by bytes
    //        scanned on `Slice(0)` rather than only every 2,048 rows.
    {
      const verifyTextOrder = (
        keys: ReadonlyArray<string | null>,
        minYields: number,
        maxYields = Infinity,
      ) => {
        let allocated = 0;
        const charge = {
          allocate(bytes: number) {
            allocated += bytes;
            return true;
          },
          free(bytes: number) {
            allocated -= bytes;
          },
        };
        const types: readonly PhysicalType[] = [TEXT, INT];
        const grouped = new GroupedRows(types, [0], [asc(1)], charge, false);
        const rows: Row[] = keys.map((k, i) => [k, i]);
        for (const batch of batchesOf(types, rows, { batchRows: 512 })) {
          expect(grouped.add(batch)).toBe(true);
        }
        let yields = 0;
        const job = grouped.sortJob(new Slice(0));
        let step = job.next();
        while (!step.done) {
          yields++;
          step = job.next();
        }
        const order = step.value;
        expect(order).not.toBeNull();
        if (order !== null) {
          const enc = new TextEncoder();
          const cmpBytes = (a: Uint8Array, b: Uint8Array): number => {
            const m = Math.min(a.length, b.length);
            for (let i = 0; i < m; i++) {
              const d = (a[i] ?? 0) - (b[i] ?? 0);
              if (d !== 0) return d;
            }
            return a.length - b.length;
          };
          const partCount = order.starts.length - 1;
          expect(partCount).toBe(new Set(keys).size);
          let prev: Uint8Array | null = null;
          for (let p = 0; p < partCount; p++) {
            const rowId = order.ids[order.starts[p] ?? 0] ?? 0;
            const val = keys[rowId] ?? null;
            if (val === null) {
              expect(p).toBe(partCount - 1);
            } else {
              const cur = enc.encode(val);
              if (prev !== null) expect(cmpBytes(prev, cur)).toBeLessThan(0);
              prev = cur;
            }
          }
        }
        expect(yields).toBeGreaterThanOrEqual(minYields);
        expect(yields).toBeLessThanOrEqual(maxYields);
        grouped.close();
        expect(allocated).toBe(0);
      };

      // (a) Radix-splitting group with strict prefixes inserted AFTER longer keys (`avail < common`):
      //     In `ByteSet.arena`, `"_A_"` sits immediately after `"shared_prefix"`, and `"A_"` sits
      //     immediately after `"shared_prefix_"`. Without `if (avail < common) common = avail;`,
      //     the prefix scan reads past `"shared_prefix"` into `"_A_"` (keeping `common = 15 > 12`),
      //     collapsing `"shared_prefix_"` and `"shared_prefix"` into unsorted bucket 0 out of order!
      const prefixClampKeys: string[] = [];
      for (let i = 0; i < 40; i++) {
        prefixClampKeys.push(`shared_prefix_A_${String(i).padStart(2, "0")}`);
      }
      prefixClampKeys.push("shared_prefix_", "A_", "shared_prefix", "_A_");
      // Keep bucket 's' under 75% at depth 0 so radix enters depth 1 without poorSplit fallback.
      for (let i = 0; i < 16; i++) {
        prefixClampKeys.push(`z_other_${String(i).padStart(2, "0")}`);
      }
      verifyTextOrder(prefixClampKeys, 1);

      // (b) Extending prefix chains (`repeat('a', g)`, leading spaces, nested `node/node/...`,
      //     and `repeat('a', g % 1500) || 'b' || g`):
      //     With immediate merge-sort fallback, `repeat('a', g)` yields ~600 times on `Slice(0)`;
      //     without `poorSplit` fallback, radix scatters ~1,468 levels (>1,500 yields).
      const chainKeys = Array.from({ length: 1_500 }, (_, i) => "a".repeat((i * 7919) % 1_500));
      verifyTextOrder(chainKeys, 10, 900);
      const spaceKeys = Array.from(
        { length: 2_000 },
        (_, i) => `${" ".repeat((i * 131) % 300)}${String(i)}`,
      );
      verifyTextOrder(spaceKeys, 10, 1_200);
      const pathKeys = Array.from(
        { length: 1_200 },
        (_, i) => `${"node/".repeat((i * 37) % 80)}leaf_${String(i)}`,
      );
      verifyTextOrder(pathKeys, 10);
      const skewedBKeys = Array.from(
        { length: 2_000 },
        (_, i) => `${"a".repeat(i % 500)}b${String((i * 7919) % 2_000)}`,
      );
      verifyTextOrder(skewedBKeys, 10, 1_200);
      reach.reach("text partition radix fallback on extending prefix chains");

      // (c) 40 keys (> 32 so radix enters the prefix scan, < 2,048 rows) sharing a 100 KB prefix
      //     and differing at the first byte after it (1 scatter level, 0 recursion): byte-counted
      //     yielding yields ~15 times during the prefix scan on `Slice(0)` vs 1 without it.
      const longPrefix = "p".repeat(102_400);
      const longPrefixKeys = Array.from(
        { length: 40 },
        (_, i) => `${longPrefix}${String.fromCharCode(48 + ((i * 7) % 40))}`,
      );
      verifyTextOrder(longPrefixKeys, 12);
      reach.reach("text partition long shared prefix yields by bytes");

      // (d) Small group (<= 32) sharing a 100 KB prefix: skipping the shared prefix BEFORE
      //     insertion sort scans 30 * 100 KB = 3 MB once (~12 yields on `Slice(0)`), whereas
      //     insertion-sorting before prefix skip compares 100 KB O(len^2) times (~100+ yields).
      const leafLongPrefixKeys = Array.from(
        { length: 30 },
        (_, i) => `${longPrefix}${String((i * 7) % 30).padStart(2, "0")}`,
      );
      verifyTextOrder(leafLongPrefixKeys, 8, 24);
      // 2-element group with 300 KB shared prefix (ascending, descending, and strict prefix):
      const hugePrefix = "q".repeat(300_000);
      verifyTextOrder([`${hugePrefix}b`, `${hugePrefix}a`], 1, 6);
      verifyTextOrder([`${hugePrefix}a`, hugePrefix], 1, 6);
      reach.reach("text partition small group skips shared prefix before insertion sort");

      // (e) 99% long shared-prefix URLs + 1% outlier keys: level 0 MUST peel off the 1% outliers
      //     into their own bucket and let level 1 skip the entire shared URL prefix in one pass,
      //     rather than bailing out to `mergeSortJob` on `maxBucket * 16 >= len * 15`. With radix
      //     peeling, 4,000 keys with a 2 KB shared URL prefix yield <= 120 times on `Slice(0)`;
      //     bailing out to `mergeSortJob` compares the 2 KB prefix ~48,000 times (> 1,000 yields).
      const urlPrefix = `https://example.com/${"segment/".repeat(250)}`;
      const urlOutlierKeys = Array.from({ length: 4_000 }, (_, i) =>
        i % 100 === 0
          ? `other_${String((i * 7919) % 4_000).padStart(5, "0")}`
          : `${urlPrefix}item_${String((i * 7919) % 4_000).padStart(5, "0")}`,
      );
      verifyTextOrder(urlOutlierKeys, 10, 200);
      reach.reach("text partition radix peels outliers before skipping long shared prefix");
    }

    // 7. `mergeSortJob` fast paths (sorted, reverse-sorted with duplicates, all-equal, nearly
    //    sorted, piecewise reversed, short natural descending/ascending runs, random with
    //    duplicates): 100% stable, bounded comparisons, and sliced yields on `Slice(0)`.
    {
      const runMergeCheck = (
        keys: readonly number[],
        opts: { maxCmps: number; minYields: number },
      ) => {
        const n = keys.length;
        const ids = new Int32Array(n);
        const temp = new Int32Array(n);
        for (let i = 0; i < n; i++) ids[i] = i;
        let cmps = 0;
        let yields = 0;
        const gen = mergeSortJob(
          ids,
          temp,
          (a, b) => {
            cmps++;
            return (keys[a] ?? 0) - (keys[b] ?? 0);
          },
          new Slice(0),
        );
        while (!gen.next().done) yields++;
        // Verify exact ascending key order AND strict stability (original index increases on ties).
        for (let i = 1; i < n; i++) {
          const prev = ids[i - 1] ?? 0;
          const cur = ids[i] ?? 0;
          const kp = keys[prev] ?? 0;
          const kc = keys[cur] ?? 0;
          expect(kp).toBeLessThanOrEqual(kc);
          if (kp === kc) expect(prev).toBeLessThan(cur);
        }
        expect(cmps).toBeLessThanOrEqual(opts.maxCmps);
        expect(yields).toBeGreaterThanOrEqual(opts.minYields);
      };

      const m = 4_096;
      // Already sorted (distinct and with duplicates): O(N) comparisons via natural run scan.
      runMergeCheck(
        Array.from({ length: m }, (_, i) => i),
        { maxCmps: m + 4, minYields: 60 },
      );
      runMergeCheck(
        Array.from({ length: m }, (_, i) => i >> 3),
        { maxCmps: m + 16, minYields: 60 },
      );
      // All-equal keys: O(N) comparisons, 100% stable.
      runMergeCheck(
        Array.from({ length: m }, () => 7),
        { maxCmps: 2 * m, minYields: 60 },
      );
      // Strictly reverse-sorted: O(N) single pass + in-place reverse.
      runMergeCheck(
        Array.from({ length: m }, (_, i) => m - i),
        { maxCmps: m - 1, minYields: 60 },
      );
      // Reverse-sorted WITH duplicate runs: O(N) + equal-run stability restoration.
      runMergeCheck(
        Array.from({ length: m }, (_, i) => Math.floor((m - 1 - i) / 7)),
        { maxCmps: 2 * m, minYields: 60 },
      );
      // Nearly sorted (two sorted halves with 1 inversion at boundary, plus 16-block sorted):
      const nearlySorted = Array.from({ length: m }, (_, i) => i);
      nearlySorted[0] = 1;
      nearlySorted[1] = 0;
      runMergeCheck(nearlySorted, { maxCmps: m * 3, minYields: 40 });
      // Piecewise reverse blocks WITH boundary tie (kills changing `< 0` to `<= 0` on reverse skip):
      const revTie = Array.from({ length: 64 }, (_, i) =>
        i < 32 ? (i < 16 ? 10 : 20) : i < 48 ? 0 : 10,
      );
      runMergeCheck(revTie, { maxCmps: 64 * 10, minYields: 1 });
      // Strictly reversed sorted blocks:
      const revBlocks = Array.from({ length: m }, (_, i) => (i < m / 2 ? m + i : i - m / 2));
      runMergeCheck(revBlocks, { maxCmps: m * 3, minYields: 40 });
      // Short natural descending runs (`(g * 7919) % 8000` -> 81 descending runs of ~99; without
      // natural descending run detection, bottom-up merge sort does > 90,000 comparisons; TimSort
      // natural runs stay <= 64,000, beating V8 `Array.sort`'s 64,105).
      runMergeCheck(
        Array.from({ length: 8_000 }, (_, g) => (g * 7919) % 8_000),
        { maxCmps: 64_000, minYields: 100 },
      );
      // Short natural ascending runs (`(g * 81) % 8000` -> 81 ascending runs of ~99):
      runMergeCheck(
        Array.from({ length: 8_000 }, (_, g) => (g * 81) % 8_000),
        { maxCmps: 64_000, minYields: 100 },
      );
      // Short descending runs WITH equal-key runs and ascending tails (exercises `[5, 3, 4]`,
      // `[5, 5, 3, 4]`, `[5, 5, 6, 4]` edge cases and strict stability):
      const mixedNatural = Array.from({ length: 1_024 }, (_, i) => {
        const block = Math.floor(i / 17);
        const pos = i % 17;
        if (block % 3 === 0) return (16 - pos) >> 1; // descending with duplicate pairs
        if (block % 3 === 1) return pos >> 1; // ascending with duplicate pairs
        return pos === 0 ? 5 : pos === 1 ? 3 : pos === 2 ? 4 : pos % 5; // 2-elem desc + asc
      });
      runMergeCheck(mixedNatural, { maxCmps: 1_024 * 12, minYields: 10 });
      // Random with heavy duplicates (stability under full merge):
      const rng = mulberry32(4242);
      runMergeCheck(
        Array.from({ length: 2_048 }, () => Math.floor(rng() * 32)),
        { maxCmps: 2_048 * 14, minYields: 40 },
      );
      reach.reach("mergeSortJob fast paths preserve stability and slice yields");
      reach.reach("mergeSortJob detects natural descending and ascending runs stably");
    }
  }, 60_000);

  it("refuses impossible caps with SQLSTATE 53200 and cleans up all balances on cancel", async () => {
    reach.beginHistory();
    const types: readonly PhysicalType[] = [INT, ANYNUM, TEXT];
    const minimum = sortMinimumBytes(types);
    const tiny = new Governor(Math.floor(minimum / 2));
    await expect(
      tiny.admit({ label: "too-small", minimumBytes: minimum, spillable: true }),
    ).rejects.toSatisfy((err: unknown) => err instanceof MemoryAdmissionError);
    expect(tiny.usedBytes).toBe(0);

    const governor = new Governor(sortGovernorCap(minimum, 0));
    const grant = await governor.admit({
      label: "cancel-merge",
      minimumBytes: minimum,
      spillable: true,
    });
    const filler = await governor.admit({
      label: "filler",
      minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
      spillable: false,
    });
    const controller = new AbortController();
    const spill = new MemorySpillService();
    let seen = 0;
    const sink = new CollectSink();
    const origPush = sink.push.bind(sink);
    sink.push = (batch) => {
      seen++;
      if (seen === 1) controller.abort(new Error("stop mid-merge"));
      return origPush(batch);
    };
    const op = new SortOperator(
      { types, keys: [asc(1), asc(2)], limit: null, offset: 0, withTies: false },
      { grant, spill, queryId: 401, signal: controller.signal },
      sink,
    );
    const rows: Row[] = Array.from({ length: 8_000 }, (_, i) => [
      i,
      BigInt(8_000 - i),
      `t${String(i)}-${"q".repeat(200)}`,
    ]);
    await expect(
      drive(new ArraySource(batchesOf(types, rows, { batchRows: 256 })), op),
    ).rejects.toThrow("stop mid-merge");
    await op.closed;
    grant.close();
    filler.close();
    expect(governor.usedBytes).toBe(0);
    expect(governor.loanedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
    reach.reach("53200 refusal and cancellation with zero balances");
  }, 60_000);
});
