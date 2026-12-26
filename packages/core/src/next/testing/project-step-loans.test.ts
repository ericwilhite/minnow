/**
 * Work-count and correctness coverage for ProjectOperator.#steps under zero free memory:
 * pre-borrowing the remembered single-row need avoids K+1 tries and K loans per row while
 * preserving exact output, outlier shrink-back, and MemoryAdmissionError fallback.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ProjectOperator, projectStepWork } from "../exec/filter.js";
import { TEXT, col, texts, valueAt } from "../exec/kernels/test-support.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import type { ScalarExpr } from "../ir/ir.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { Batch } from "../vector/vector.js";

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());

describe("ProjectOperator.#steps loan reuse under zero free memory", () => {
  it("uses ~1 try and ~1 loan per row across batches when free memory is zero", async () => {
    const N = 256;
    const rowsA = Array.from({ length: N }, (_, i) => `alpha_${String(i)}_${"a".repeat(80)}`);
    const rowsB = Array.from({ length: N }, (_, i) => `BETA_${String(i)}_${"b".repeat(80)}`);
    const batch: Batch = {
      length: N,
      selection: null,
      columns: [texts(rowsA), texts(rowsB)],
    };
    const exprs: ScalarExpr[] = [
      { op: "call", fn: "upper", type: TEXT, args: [col(0, TEXT)] },
      { op: "call", fn: "lower", type: TEXT, args: [col(1, TEXT)] },
    ];

    const governor = new Governor(16 << 20);
    const grant = await governor.admit({ label: "proj", minimumBytes: 0, spillable: true });
    const competitor = await governor.admit({ label: "comp", minimumBytes: 0, spillable: true });
    const arena = new OutputArena(grant, N);
    const out0: unknown[] = [];
    const out1: unknown[] = [];
    let growCalls = 0;

    const op = new ProjectOperator(
      exprs,
      { arena, params: { slots: [] }, input: [TEXT, TEXT] },
      {
        push: (b) => {
          const active = b.selection?.count ?? b.length;
          const c0 = b.columns[0];
          const c1 = b.columns[1];
          if (c0 === undefined || c1 === undefined) throw new Error("Missing output columns");
          for (let k = 0; k < active; k++) {
            const row = b.selection?.rows[k] ?? k;
            out0.push(valueAt(c0, row));
            out1.push(valueAt(c1, row));
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      },
      {
        available: () =>
          Math.max(
            0,
            grant.held -
              grant.allocated +
              Math.max(0, governor.capBytes - governor.reserveBytes - governor.usedBytes),
          ),
        signal: new AbortController().signal,
        grow: async (bytes) => {
          growCalls++;
          return await grant.borrow(bytes);
        },
        releaseIdle: () => grant.release(grant.held - grant.allocated),
      },
    );

    try {
      grant.release(grant.held - grant.allocated);
      expect(
        competitor.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes),
      ).toBe(true);

      Object.assign(projectStepWork, { tries: 0, loans: 0, rows: 0 });
      op.push(batch);
      await op.ready();
      op.push(batch);
      await op.ready();

      const totalRows = 2 * N;
      expect(out0).toEqual([
        ...rowsA.map((s) => s.toUpperCase()),
        ...rowsA.map((s) => s.toUpperCase()),
      ]);
      expect(out1).toEqual([
        ...rowsB.map((s) => s.toLowerCase()),
        ...rowsB.map((s) => s.toLowerCase()),
      ]);
      expect(projectStepWork.rows).toBe(totalRows);
      // Row 0 of batch 0 learns the combined need (2 loans, 3 tries); every other row takes 1 loan & 1 try.
      expect(growCalls).toBeLessThanOrEqual(totalRows + 2);
      expect(projectStepWork.loans).toBeLessThanOrEqual(totalRows + 2);
      expect(projectStepWork.tries).toBeLessThanOrEqual(totalRows + 4);
    } finally {
      await op.closed;
      arena.close();
      grant.close();
      competitor.close();
      expect(governor.usedBytes).toBe(0);
    }
  });

  it("shrinks after a wide outlier row and falls back cleanly if a tightened reserve rejects the hint", async () => {
    const rowsA = ["x".repeat(60_000), "tiny1", "tiny2", "tiny3", "tiny4"];
    const rowsB = ["y".repeat(60_000), "SMALL1", "SMALL2", "SMALL3", "SMALL4"];
    const batch: Batch = {
      length: rowsA.length,
      selection: null,
      columns: [texts(rowsA), texts(rowsB)],
    };
    const exprs: ScalarExpr[] = [
      { op: "call", fn: "upper", type: TEXT, args: [col(0, TEXT)] },
      { op: "call", fn: "lower", type: TEXT, args: [col(1, TEXT)] },
    ];

    const governor = new Governor(16 << 20);
    const grant = await governor.admit({ label: "proj", minimumBytes: 0, spillable: true });
    const competitor = await governor.admit({ label: "comp", minimumBytes: 0, spillable: true });
    const arena = new OutputArena(grant, rowsA.length);
    const seen: string[] = [];
    const asked: number[] = [];
    let allowLarge = true;

    const op = new ProjectOperator(
      exprs,
      { arena, params: { slots: [] }, input: [TEXT, TEXT] },
      {
        push: (b) => {
          const active = b.selection?.count ?? b.length;
          const c0 = b.columns[0];
          const c1 = b.columns[1];
          if (c0 === undefined || c1 === undefined) throw new Error("Missing output columns");
          for (let k = 0; k < active; k++) {
            const row = b.selection?.rows[k] ?? k;
            seen.push(`${String(valueAt(c0, row))}|${String(valueAt(c1, row))}`);
          }
          // After row 0 (outlier), simulate tightened reserve so row 1 cannot borrow 120 KiB.
          if (seen.length === 1) allowLarge = false;
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      },
      {
        available: () => 0,
        signal: new AbortController().signal,
        grow: async (bytes) => {
          asked.push(bytes);
          if (!allowLarge && bytes > 16_384)
            throw new MemoryAdmissionError("tight reserve", bytes, 0);
          return await grant.borrow(bytes);
        },
        releaseIdle: () => grant.release(grant.held - grant.allocated),
      },
    );

    try {
      grant.release(grant.held - grant.allocated);
      expect(
        competitor.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes),
      ).toBe(true);
      op.push(batch);
      await op.ready();

      expect(seen).toEqual(
        rowsA.map((a, i) => `${a.toUpperCase()}|${(rowsB[i] ?? "").toLowerCase()}`),
      );
      // Last rows must borrow small amounts, not the outlier's ~120 KiB.
      expect(asked.at(-1)).toBeLessThan(16_384);
    } finally {
      await op.closed;
      arena.close();
      grant.close();
      competitor.close();
      expect(governor.usedBytes).toBe(0);
    }
  });

  it.each(seedsFor("next-project-step-pglite", [0xd301]))(
    "matches PGlite on multi-expression text projections over random rows (seed %i)",
    async (seed) => {
      const rand = mulberry32(seed);
      await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 22 << 20,
      });
      try {
        const ddl = "CREATE TABLE p (id INT PRIMARY KEY, a TEXT, b TEXT)";
        await db.execute(ddl);
        await pg.exec(ddl);

        const vals: string[] = [];
        for (let i = 1; i <= 200; i++) {
          const a =
            rand() < 0.1 ? "NULL" : `'${"a".repeat(20 + Math.floor(rand() * 200))}_${String(i)}'`;
          const b =
            rand() < 0.1 ? "NULL" : `'${"B".repeat(20 + Math.floor(rand() * 200))}_${String(i)}'`;
          vals.push(`(${String(i)}, ${a}, ${b})`);
        }
        const ins = `INSERT INTO p VALUES ${vals.join(",")}`;
        await db.execute(ins);
        await pg.exec(ins);

        const sql =
          "SELECT id, upper(a), lower(b), COALESCE(a, '') || '|' || COALESCE(b, '') FROM p ORDER BY id";
        const mRows = (await db.query(sql)).tuples();
        const pRows = (await pg.query(sql)).rows.map((r) =>
          Object.values(r as Record<string, unknown>),
        );
        expect(mRows).toEqual(pRows);
      } finally {
        await db.close();
      }
    },
    60_000,
  );
});
