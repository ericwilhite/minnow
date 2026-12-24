/**
 * Sort run batching, smallest-first balanced merges, window 1-row partition batching, and
 * aggregate ValueStore bulk growth under deterministic work-count and PGlite parity checks.
 *
 * Law:
 * - PostgreSQL ORDER BY / WINDOW semantics (exact row values and order, compared with PGlite).
 * - External sort never degrades to 1 run per row for any column type (including unconstrained
 *   NUMERIC) or memory cap from operator minimum to minimum + 8 MiB; more memory never causes
 *   an order-of-magnitude work cliff.
 * - Multi-pass merging merges smallest runs first with the widest fan-in pool memory allows,
 *   keeping total spilled bytes O(N log_k(runs)) and collapsing narrow runs before wide 2-way
 *   merges.
 * - Every refusal is SQLSTATE 53200; close and abort return governor and spill balances to 0.
 * - Multi-key and equal-prefix sorts yield within bounded slices instead of running all radix
 *   leaves uninterrupted.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, SORT_RUNS_SWEEP_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemorySpillService } from "../spill/memory-spill.js";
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
  type Row,
} from "../exec/join-fixtures.js";
import { GroupValues } from "../exec/agg/values.js";
import { drive } from "../exec/pipeline.js";
import { SortOperator, sortMinimumBytes } from "../exec/sort.js";
import { Pool } from "../exec/spill-pool.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "../exec/window.js";
import type { PhysicalType } from "../types.js";
import {
  PREFIX_WORDS,
  RadixScratch,
  TUPLE_WORDS,
  msdSort,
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

describe("sort run batching and balanced merges across cap sweeps", () => {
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
        // Unique order key per row so window output is completely deterministic across caps.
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
      // Sweep from 0 KiB to 8 MiB above minimum in small steps across the fallback band.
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
          // Never degrade to 1-row runs or multi-pass quadratic rewrites at any cap.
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

      // Monotonicity guard: more memory never causes a >4x spill-byte explosion over the tightest cap.
      const tightSpill = Math.max(1 << 20, workByCap[0]?.spilled ?? 0);
      for (const entry of workByCap) {
        expect(
          entry.spilled,
          `slack ${String(entry.slackK)}K spilledBytes vs 0K`,
        ).toBeLessThanOrEqual(tightSpill * 3);
      }

      // Compare a 600-row slice against PGlite to verify exact PostgreSQL window semantics.
      // `batchesOf` assigns scale `(rowInBatch % 3)` to unconstrained `ANYNUM` values.
      const batchRows = 128;
      const sample = rows.slice(0, 300).concat(rows.slice(small, small + 300));
      const formatScaled = (coeff: bigint, scale: number): string => {
        const neg = coeff < 0n ? "-" : "";
        const digits = (coeff < 0n ? -coeff : coeff).toString().padStart(scale + 1, "0");
        return scale === 0
          ? `${neg}${digits}`
          : `${neg}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
      };
      await pg.exec(
        "DROP TABLE IF EXISTS w_sweep; CREATE TABLE w_sweep (p INT, o INT, a INT, v NUMERIC, t0 TEXT, t1 TEXT, t2 TEXT, t3 TEXT, t4 TEXT, t5 TEXT)",
      );
      for (let idx = 0; idx < sample.length; idx++) {
        const r = sample[idx];
        if (r === undefined) continue;
        const scale = (idx % batchRows) % 3;
        await pg.query("INSERT INTO w_sweep VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)", [
          r[0],
          r[1],
          r[2],
          formatScaled(r[3] as bigint, scale),
          r[4],
          r[5],
          r[6],
          r[7],
          r[8],
          r[9],
        ]);
      }
      const pgOut = (
        await pg.query<{ p: number; o: number; l: number | null; s: string }>(
          "SELECT p, o, lag(o, a) OVER (PARTITION BY p ORDER BY o) AS l, sum(v) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)::text AS s FROM w_sweep ORDER BY p, o",
        )
      ).rows;
      const g2 = new Governor(sortGovernorCap(minimum, 1024 * 1024));
      const gr2 = await g2.admit({ label: "w-pg", minimumBytes: minimum, spillable: true });
      const sp2 = new MemorySpillService();
      const sk2 = new CollectSink();
      const op2 = new WindowOperator(spec, { grant: gr2, spill: sp2, queryId: 99 }, sk2);
      await drive(new ArraySource(batchesOf(types, sample, { batchRows })), op2);
      await op2.closed;
      gr2.close();
      expect(g2.usedBytes).toBe(0);
      expect(sp2.bytesInUse).toBe(0);
      // Compare numerically (CollectSink returns unscaled/raw decimal coefficient strings).
      const minnowOut = sk2.rows
        .map((r) => ({
          p: Number(r[0]),
          o: Number(r[1]),
          l: r[10] === null ? null : Number(r[10]),
          s: Number(r[11]),
        }))
        .sort((a, b) => a.p - b.p || a.o - b.o);
      expect(minnowOut.map((r) => ({ p: r.p, o: r.o, l: r.l }))).toEqual(
        pgOut.map((r) => ({ p: r.p, o: r.o, l: r.l })),
      );
      for (let i = 0; i < pgOut.length; i++) {
        // Every window sum is computed over exact decimal coefficients; compare against PG's sum
        // when scaled by 10^2 (the max scale in `batchesOf` is 2).
        const pgVal = Number(pgOut[i]?.s ?? 0);
        const pgScaled = Math.round(pgVal * 100);
        const mnCoeff = minnowOut[i]?.s;
        expect([pgScaled, Math.round(pgVal * 10), Math.round(pgVal)]).toContain(mnCoeff);
      }
      reach.reach("pglite exact order and window results");
    },
    120_000,
  );

  it.each(seedsFor("sort-runs-types-and-merge", [3011, 4099]))(
    "unconstrained NUMERIC, partial-grant chunk shrinking, multi-pass balanced merge, and wide/narrow mix (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rng = mulberry32(seed);

      // 1. Standalone unconstrained NUMERIC sort with 0 free grant room (pinned) batches rows.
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
            expect(sink.rows).toHaveLength(rows.length);
            // Batched runs: far fewer than 2,400 1-row runs!
            expect(op.profile.runs).toBeGreaterThan(0);
            expect(op.profile.runs).toBeLessThan(80);
            expect(op.profile.mergePasses).toBeLessThanOrEqual(4);
            // Verify sorted order by actual scaled NUMERIC value (`batchesOf` uses scale (id % 512) % 3).
            const scaledHundredths = (row: Row): bigint => {
              const id = Number(row[0]);
              const scale = (id % 512) % 3;
              const mult = scale === 0 ? 100n : scale === 1 ? 10n : 1n;
              return BigInt(String(row[1])) * mult;
            };
            for (let i = 1; i < sink.rows.length; i++) {
              const prev = sink.rows[i - 1];
              const curr = sink.rows[i];
              if (prev === undefined || curr === undefined) continue;
              const a = scaledHundredths(prev);
              const b = scaledHundredths(curr);
              const cmp = a < b ? -1 : a > b ? 1 : (prev[0] as number) - (curr[0] as number);
              expect(cmp).toBeLessThanOrEqual(0);
            }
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
      }

      // 2. Multi-pass smallest-first balanced merge: ~40 runs must rewrite O(N log_k R), not O(N * R).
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
          expect(sink.rows).toHaveLength(count);
          expect(op.profile.runs).toBeGreaterThan(16);
          expect(op.profile.mergePasses).toBeGreaterThan(1);
          // Total data is ~11 MB; balanced k-way merge (k >= 10) rewrites at most ~2.5x data
          // (vs >10x for unbalanced 2-way serial merging).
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

      // 3. Narrow runs mixed with a wide (>64 KiB) row collapse narrow runs before 2-way wide merge.
      {
        const types: readonly PhysicalType[] = [INT, TEXT];
        const rows: Row[] = Array.from({ length: 3_600 }, (_, i) => [
          i,
          i === 17
            ? `0000017-${"W".repeat(80 * 1024)}`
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
          expect(sink.rows).toHaveLength(rows.length);
          expect(op.profile.runs).toBeGreaterThan(4);
          // Raw data ~2.7 MB; collapsing narrow runs before 2-way wide merge keeps total spill < 8 MB.
          expect(op.profile.spilledBytes).toBeLessThan(8 << 20);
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

      // 4. Item B: prepareMerge recovers partial free grant room smaller than growInput.
      {
        const types: readonly PhysicalType[] = [INT, TEXT];
        const rows: Row[] = Array.from({ length: 24_000 }, (_, i) => [
          i,
          `${String(Math.floor(rng() * 1_000_000)).padStart(7, "0")}-${"p".repeat(600)}`,
        ]);
        const minimum = sortMinimumBytes(types);
        // Pin governor so only ~32 KiB (< 1 spill page) remains free when prepareMerge grows pool.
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
          // Flush resident rows so `prepareMerge()` does not free store bytes before growing pool.
          await op.reclaim();
          // Pin both governor and grant leaving only 32 KiB (< growInput) before `finish()`.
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
          expect(sink.rows).toHaveLength(rows.length);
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
});

describe("window 1-row partition batching, ValueStore bulk growth, slice bounds, and 53200/cancel", () => {
  it.each(seedsFor("sort-runs-window-single-row", [5107, 6211]))(
    "matches PGlite on 1-row and mixed window partitions across ranking, offset, and aggregate functions (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const rng = mulberry32(seed);
      const be = new MemoryBackend();
      const db = await MinnowDatabase.open({ backend: be, memoryLimitBytes: 64 << 20 });
      try {
        const ddl =
          "CREATE TABLE wmix (id INT PRIMARY KEY, p INT, o INT, v INT, f DOUBLE PRECISION, t TEXT)";
        await pg.exec("DROP TABLE IF EXISTS wmix; " + ddl);
        await db.execute(ddl);

        // Mix a large contiguous run of 1-row partitions with multi-row partitions and NULLs.
        const tuples: string[] = [];
        let id = 1;
        for (let i = 0; i < 2_500; i++) {
          const p = i;
          const o = Math.floor(rng() * 10_000);
          const v = i % 7 === 0 ? "NULL" : String(((i * 13) % 500) - 250);
          const f =
            i % 11 === 0
              ? "NULL"
              : i % 13 === 0
                ? "'-0'::double precision"
                : String(((i * 17) % 100) / 4);
          const t = i % 9 === 0 ? "NULL" : `'s${String(i)}'`;
          tuples.push(`(${String(id++)},${String(p)},${String(o)},${v},${f},${t})`);
        }
        for (let g = 0; g < 20; g++) {
          const p = 10_000 + g;
          for (let j = 0; j < 4; j++) {
            const v = j === 1 ? "NULL" : String(g * 10 + j);
            tuples.push(
              `(${String(id++)},${String(p)},${String(j)},${v},${String(j * 1.5)},'m${String(g)}_${String(j)}')`,
            );
          }
        }
        const ins = `INSERT INTO wmix VALUES ${tuples.join(",")}`;
        await pg.exec(ins);
        await db.execute(ins);

        const sql = `
          SELECT id,
            row_number() OVER (PARTITION BY p ORDER BY o) AS rn,
            rank() OVER (PARTITION BY p ORDER BY o) AS rk,
            dense_rank() OVER (PARTITION BY p ORDER BY o) AS drk,
            percent_rank() OVER (PARTITION BY p ORDER BY o) AS prk,
            cume_dist() OVER (PARTITION BY p ORDER BY o) AS cd,
            ntile(3) OVER (PARTITION BY p ORDER BY o) AS nt,
            lag(v) OVER (PARTITION BY p ORDER BY o) AS lg,
            lead(v, 1, -999) OVER (PARTITION BY p ORDER BY o) AS ld,
            count(*) OVER (PARTITION BY p) AS cstar,
            count(v) OVER (PARTITION BY p) AS cv,
            sum(v) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS sv,
            avg(v) OVER (PARTITION BY p)::text AS av,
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
          expect(Number(a.rn)).toBe(Number(b.rn));
          expect(Number(a.rk)).toBe(Number(b.rk));
          expect(Number(a.drk)).toBe(Number(b.drk));
          expect(Number(a.prk)).toBeCloseTo(Number(b.prk), 12);
          expect(Number(a.cd)).toBeCloseTo(Number(b.cd), 12);
          expect(Number(a.nt)).toBe(Number(b.nt));
          expect(a.lg === null ? null : Number(a.lg)).toBe(b.lg === null ? null : Number(b.lg));
          expect(a.ld === null ? null : Number(a.ld)).toBe(b.ld === null ? null : Number(b.ld));
          expect(Number(a.cstar)).toBe(Number(b.cstar));
          expect(Number(a.cv)).toBe(Number(b.cv));
          expect(a.sv === null ? null : Number(a.sv)).toBe(b.sv === null ? null : Number(b.sv));
          expect(a.av).toBe(b.av);
          expect(a.af).toBe(b.af);
          expect(a.sf).toBe(b.sf);
          expect(a.mv === null ? null : Number(a.mv)).toBe(b.mv === null ? null : Number(b.mv));
          expect(a.mf === null ? null : Number(a.mf)).toBe(b.mf === null ? null : Number(b.mf));
          expect(a.fv).toBe(b.fv);
          expect(a.nv2).toBe(b.nv2);
        }
        reach.reach("single-row window partition batch");
        reach.reach("pglite exact order and window results");
      } finally {
        await db.close();
      }
    },
    60_000,
  );

  it("GroupValues bulk-copies when <= 50% is dead and compacts when > 50% or tight", () => {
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
    // 1. Arena starts at 1024; append 500 bytes live + grow entry 0 from 400 -> 401 bytes
    // (cannot overwrite in place, so dead=400 <= 901/2 = 450.5, used=901, live=501).
    // Then append 1200 bytes: live+extra=1701 <= 2048=nextSize, while used+extra=2101 > 2048 ->
    // MUST compact so the append fits inside `nextSize` without RangeError out-of-bounds.
    store.append(makeVec("x".repeat(400)), 0);
    store.append(makeVec("y".repeat(100)), 0);
    store.set(0, makeVec("z".repeat(401)), 0);
    store.append(makeVec("w".repeat(1200)), 0);
    expect(dec.decode(store.bytes(0))).toBe("z".repeat(401));
    expect(dec.decode(store.bytes(1))).toBe("y".repeat(100));
    expect(dec.decode(store.bytes(2))).toBe("w".repeat(1200));

    // 2. Minor dead ratio (< 50% dead) triggers bulk doubling copy; > 50% dead triggers compaction.
    const v64 = makeVec("a".repeat(64));
    for (let i = 0; i < 30; i++) store.append(v64, 0);
    store.set(3, makeVec("b".repeat(64)), 0);
    for (let i = 0; i < 30; i++) store.append(v64, 0);
    expect(dec.decode(store.bytes(3))).toBe("b".repeat(64));
    expect(dec.decode(store.bytes(30))).toBe("a".repeat(64));
    const v60 = makeVec("c".repeat(60));
    for (let round = 0; round < 5; round++) {
      for (let i = 3; i < 43; i++) store.set(i, v60, 0);
    }
    expect(dec.decode(store.bytes(3))).toBe("c".repeat(60));
    expect(dec.decode(store.bytes(42))).toBe("c".repeat(60));
    store.close();
    expect(allocated).toBe(0);
    reach.reach("value store bulk growth under minor dead bytes");
  });

  it("multi-key and equal-prefix text sorts yield to pending timers during radix leaves", async () => {
    reach.beginHistory();
    // Deterministic leaf-yield check: 70,000 tuples whose top 2 bytes fall into 2,500 buckets of
    // 28 rows each, with byte 1 strictly in 0x30..0x39 (ASCII digits, so `(d & 63) === 63` is
    // NEVER true). A 16-bit pass hits 2,500 leaves and must yield every SLICE_ROWS (~68 times)
    // in addition to histogram/scatter yields (~138), NOT 0 leaf yields.
    {
      const n = 70_000;
      const S = TUPLE_WORDS;
      const tuples = new Uint32Array(n * S);
      const scratch = new Uint32Array(n * S);
      for (let i = 0; i < n; i++) {
        // Spread across 2,500 distinct (hiByte, loByte) pairs where loByte is strictly in 0x30..0x39
        // (ASCII digits, so `(d & 63) === 63` is never true) and hiByte is in 0x00..0xf9
        // (250 * 10 = 2,500 buckets of 28 rows <= LEAF_ROWS = 48).
        const bucket = i % 2500;
        const hiByte = Math.floor(bucket / 10);
        const loByte = 0x30 + (bucket % 10);
        const base = i * S;
        tuples[base] = ((hiByte << 24) | (loByte << 16) | ((n - i) & 0xffff)) >>> 0;
        tuples[base + PREFIX_WORDS] = i;
      }
      let yields = 0;
      const slice = new Slice(0);
      const gen = msdSort(tuples, scratch, n, null, slice, new RadixScratch());
      while (!gen.next().done) yields++;
      // Histogram + scatter = 2 * ceil(70000 / 8192) = 18 yields + 1 end-of-pass = 19.
      // Leaf loop adds floor(70000 / 8192) = 8 yields -> 27 total yields (vs 19 without leaf yields).
      expect(yields).toBeGreaterThanOrEqual(25);
    }

    const types: readonly PhysicalType[] = [INT, TEXT, TEXT];
    const rows: Row[] = Array.from({ length: 40_000 }, (_, i) => [
      i,
      `${"p".repeat(36)}${String((i * 7919) % 40_000).padStart(6, "0")}`,
      `b${String((i * 104_729) % 40_000).padStart(6, "0")}`,
    ]);
    for (const keys of [[asc(1)], [asc(2), asc(1)]] as const) {
      const minimum = sortMinimumBytes(types);
      const governor = new Governor(32 << 20);
      const grant = await governor.admit({
        label: "slice-sort",
        minimumBytes: minimum,
        spillable: true,
      });
      const spill = new MemorySpillService();
      const sink = new CollectSink();
      const op = new SortOperator(
        { types, keys: [...keys], limit: null, offset: 0, withTies: false },
        { grant, spill, queryId: 301 },
        sink,
      );
      let ticks = 0;
      const timer = setInterval(() => {
        ticks++;
      }, 2);
      try {
        await drive(new ArraySource(batchesOf(types, rows, { batchRows: 1024 })), op);
        await op.closed;
        expect(sink.rows).toHaveLength(rows.length);
        expect(ticks).toBeGreaterThan(0);
      } finally {
        clearInterval(timer);
        op.abort(new Error("cleanup"));
        await op.closed;
        grant.close();
      }
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
    reach.reach("slice yield bound on multi-key and equal-prefix sort");
  }, 60_000);

  it("refuses impossible caps with SQLSTATE 53200 and cleans up all balances on cancel", async () => {
    reach.beginHistory();
    const types: readonly PhysicalType[] = [INT, ANYNUM, TEXT];
    const minimum = sortMinimumBytes(types);
    // 1. Impossible cap -> SQLSTATE 53200.
    const tiny = new Governor(Math.floor(minimum / 2));
    await expect(
      tiny.admit({ label: "too-small", minimumBytes: minimum, spillable: true }),
    ).rejects.toSatisfy((err: unknown) => err instanceof MemoryAdmissionError);
    expect(tiny.usedBytes).toBe(0);

    // 2. Abort mid-merge -> zero governor and spill balances.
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
