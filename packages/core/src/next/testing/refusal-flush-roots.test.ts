/**
 * A flush is admitted against one root cut and published under another (write/engine.ts
 * `#flushAdmits`, `#nextRootIf`). Between the flush's revalidation and the cut its root takes, rows
 * may reach a quiet table whose separately created index builds no root covers yet. The cut then
 * falls below those builds, to a catalog that does not have the flushed table. Before the fix the
 * root assembly threw "A root must carry every table root it publishes (see #flushable)", and every
 * later write failed with it until the database was closed and reopened.
 *
 * Law: a refused or cancelled transaction changes nothing, and every later write behaves as if it
 * never ran (PostgreSQL: a failed transaction's changes are discarded; memory/governor.ts: a
 * refusal is typed, recoverable, and leaves the write path usable). A flush the cut no longer
 * admits is abandoned and retried, as a catalog change already abandons one.
 *
 * Generated: tables × indexes (secondary, created by separate statements, or unique with the table)
 * × rows × memtable size × the first transaction (refused at the 32 MiB cap, cancelled during its
 * memory relief, or committed into all tables but the first) × which flush pauses at its cut × the
 * table written there and whether that write is still open or committed. Then every table takes new
 * rows in its own transactions, and the rows match the model before and after a reopen.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, REFUSAL_FLUSH_ROOTS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import type { WritePathImpl } from "../write/engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const MiB = 1 << 20;
const COLUMNS = Array.from({ length: 4 }, (_, c) => column("c" + String(c), INT, false));

/** Keys `from + count - 1` … `from`: every column holds the key. */
function descending(
  from: number,
  count: number,
): { values: number[]; rows: ReturnType<typeof batch> } {
  const values = Array.from({ length: count }, (_, k) => from + count - 1 - k);
  return { values, rows: batch(...COLUMNS.map(() => ints(values))) };
}

async function keysOf(path: WritePathImpl, tables: readonly number[]): Promise<number[][]> {
  const pin = path.pin();
  try {
    const out: number[][] = [];
    for (const table of tables)
      out.push((await rowsOf(pin, table)).map((row) => Number(row[0])).sort((a, b) => a - b));
    return out;
  } finally {
    pin.release();
  }
}

function sortedKeys(model: ReadonlyArray<readonly number[]>): number[][] {
  return model.map((keys) => [...keys].sort((a, b) => a - b));
}

const caseArb = fc.record({
  tables: fc.integer({ min: 2, max: 8 }),
  unique: fc.boolean(),
  rows: fc.integer({ min: 2, max: 24 }),
  memtableRows: fc.constantFrom(null, 2),
  first: fc.constantFrom("cap" as const, "cancel" as const, "commit" as const),
  pauseAt: fc.integer({ min: 1, max: 3 }),
  target: fc.nat({ max: 7 }),
  atCut: fc.constantFrom("open" as const, "committed" as const),
});
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

/**
 * Pinned shapes. Before the fix the cap and commit ones failed every time; the cancelled one
 * leaves no frozen memtable behind (its rows never left the live one), and is kept as coverage.
 */
const PINNED: Case[] = [
  // #70's counterexample class: a cap refusal over separately created indexes.
  {
    tables: 3,
    unique: false,
    rows: 2,
    memtableRows: null,
    first: "cap",
    pauseAt: 1,
    target: 0,
    atCut: "committed",
  },
  {
    tables: 8,
    unique: false,
    rows: 2,
    memtableRows: null,
    first: "cap",
    pauseAt: 1,
    target: 0,
    atCut: "open",
  },
  // Cancelled before its last statement.
  {
    tables: 3,
    unique: false,
    rows: 4,
    memtableRows: null,
    first: "cancel",
    pauseAt: 1,
    target: 0,
    atCut: "committed",
  },
  // No refusal at all: committed writes to later tables, then rows into the first.
  {
    tables: 2,
    unique: false,
    rows: 6,
    memtableRows: 2,
    first: "commit",
    pauseAt: 1,
    target: 0,
    atCut: "committed",
  },
];

for (const seed of seedsFor("next-refusal-flush-roots", [0x7f1, 0x7f2]))
  it(`a flush whose root cut moved is retried, not fatal (seed ${String(seed)})`, async () => {
    const reach = createReach("refusal flush roots", REFUSAL_FLUSH_ROOTS_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        let phase: "off" | "pause" = "off";
        let seen = 0;
        const cancel = new AbortController();
        let arrived!: () => void;
        let resume!: () => void;
        const atCut = new Promise<"cut">((resolve) => {
          arrived = () => resolve("cut");
        });
        const gate = new Promise<void>((resolve) => {
          resume = resolve;
        });
        // Committed rows stay in a live memtable until one fills: small ones give "commit" flushes.
        const memtableRows = c.first === "commit" ? 2 : (c.memtableRows ?? undefined);
        const h = new Harness("strict", "sim", memtableRows, undefined, {
          merges: { mode: "off" },
          rootSelectionBoundary: async (boundary, kind) => {
            if (boundary !== "before" || kind !== "flush") return;
            if (phase === "pause" && ++seen === c.pauseAt) {
              phase = "off";
              arrived();
              await gate;
            }
          },
        });
        const governor = new Governor(32 * MiB);
        Object.defineProperty(h, "governor", { value: governor });
        let path = await h.open();
        try {
          const tables: number[] = [];
          for (let t = 0; t < c.tables; t++) {
            await autocommit(path, async (st) => {
              const unique = c.unique
                ? {
                    unique: [1, 2, 3].map((col) => ({
                      name: `u${String(t)}_${String(col)}`,
                      columns: [col],
                    })),
                  }
                : {};
              const created = await st.changeCatalog({
                kind: "createTable",
                table: tableInput("t" + String(t), COLUMNS, unique),
              });
              tables.push(created.id ?? 0);
            });
            if (!c.unique)
              for (const col of [1, 2, 3])
                await autocommit(path, async (st) => {
                  const table = tables[t] ?? 0;
                  await st.changeCatalog({
                    kind: "createIndex",
                    index: {
                      name: `i${String(t)}_${String(col)}`,
                      tableId: table,
                      columnIds: [path.catalog.table(table)?.columns[col]?.id ?? 0],
                      unique: false,
                      role: "secondary",
                    },
                  });
                });
          }
          let wide = 0;
          await autocommit(path, async (st) => {
            const created = await st.changeCatalog({
              kind: "createTable",
              table: tableInput("w", [column("id", INT, false), column("v", TEXT)]),
            });
            wide = created.id ?? 0;
          });
          const model: number[][] = tables.map(() => []);

          // The first transaction: rows into every table (all but the first when it commits), then
          // a value the cap refuses, or a cancellation, or a commit.
          const into = c.first === "commit" ? tables.slice(1) : tables;
          const tx = await path.begin();
          const statement = tx.statement({ rules, signal: cancel.signal });
          let refused: unknown = null;
          try {
            for (const table of into)
              await statement.table(table).insert(descending(0, c.rows).rows, null);
            if (c.first === "cap")
              await statement
                .table(wide)
                .insert(batch(ints([1]), texts(["v".repeat(40 * MiB)])), null);
            if (c.first === "cancel") {
              cancel.abort(new Error("cancelled by the test"));
              await statement.table(wide).insert(batch(ints([1]), texts(["v"])), null);
            }
            await statement.end();
          } catch (error) {
            refused = error;
            statement.rollback();
            tx.rollback();
          }
          // The outcome this history chose, exactly (#86 review: a memory refusal where a cancel
          // was intended, or a refusal where a commit was, must fail the history).
          if (c.first === "commit") expect(refused, "the first transaction commits").toBeNull();
          if (c.first === "cancel") {
            expect(cancel.signal.aborted, "the cancel was sent").toBe(true);
            expect(refused, "the first transaction is cancelled").toBe(cancel.signal.reason);
          }
          if (c.first === "cap")
            expect(refused, "a refusal is the typed 53200").toMatchObject({ sqlState: "53200" });
          if (refused === null) {
            await (
              await tx.commit(null)
            ).durable;
            for (const table of into) {
              const t = tables.indexOf(table);
              model[t] = [...(model[t] ?? []), ...descending(0, c.rows).values];
            }
            reach.reach("committed first");
            // A second commit to the same tables fills their memtables: their flushes pause below.
            phase = "pause";
            for (const table of into) {
              const t = tables.indexOf(table);
              const more = descending(500_000, c.rows);
              await autocommit(path, (st) => st.table(table).insert(more.rows, null));
              model[t] = [...(model[t] ?? []), ...more.values];
            }
          } else reach.reach(c.first === "cancel" ? "cancelled" : "past the cap");
          expect(await keysOf(path, tables), "a refused transaction wrote nothing").toEqual(
            sortedKeys(model),
          );
          expect(await keysOf(path, [wide]), "the refused wide row is not there").toEqual([[]]);

          // The k-th flush from here pauses at its cut, and a write reaches table `target` there.
          if (seen < c.pauseAt) phase = "pause";
          const idle = path.quiesce().then(() => "idle" as const);
          idle.catch(() => undefined);
          const reached = await Promise.race([atCut, idle]);
          phase = "off";
          if (reached === "cut") {
            const t = c.target % tables.length;
            const at = descending(50_000_000, c.rows);
            if (c.atCut === "committed") {
              await autocommit(path, (st) => st.table(tables[t] ?? 0).insert(at.rows, null));
              resume();
            } else {
              const open = await path.begin();
              const st = open.statement({ rules });
              await st.table(tables[t] ?? 0).insert(at.rows, null);
              await st.end();
              resume();
              await (
                await open.commit(null)
              ).durable;
            }
            model[t] = [...(model[t] ?? []), ...at.values];
            reach.reach(
              c.atCut === "committed" ? "committed at a flush cut" : "open at a flush cut",
            );
          } else resume();
          await idle;
          if (path.maintenance.flushesCutMoved > 0) reach.reach("flush cut moved");

          // Every table takes new rows in its own transactions.
          for (const round of [1, 2])
            for (let t = 0; t < tables.length; t++) {
              const next = descending(round * 1_000_000, c.rows);
              await autocommit(path, (st) => st.table(tables[t] ?? 0).insert(next.rows, null));
              model[t] = [...(model[t] ?? []), ...next.values];
            }
          const sorted = sortedKeys(model);
          expect(await keysOf(path, tables), "rows after the retries").toEqual(sorted);
          if (refused !== null) reach.reach("every table written after a refusal");

          path = await h.reopen();
          expect(await keysOf(path, tables), "rows after a reopen").toEqual(sorted);
          for (const table of tables) {
            const next = descending(90_000_000, 1);
            await autocommit(path, (st) => st.table(table).insert(next.rows, null));
          }
          reach.reach("written after a reopen");
        } finally {
          resume();
          await h.close();
        }
        expect(governor.usedBytes, "everything returned at close").toBe(0);
      }),
      { seed, numRuns: 16, examples: PINNED.map((c) => [c]) },
    );
    reach.assertReached();
  });
