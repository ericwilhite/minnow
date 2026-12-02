/**
 * TRUNCATE in the write path (catalog op `truncateTable`, write/engine.ts `truncateTableState`):
 * the table keeps its definition and gets empty storage, transactionally.
 *
 * Law: PostgreSQL 18 TRUNCATE: it removes every row of each named table; it is transactional (it
 * rolls back, and ROLLBACK TO a savepoint taken before it undoes it); a table another table's
 * foreign key references is refused (0A000, "cannot truncate a table referenced in a foreign key
 * constraint") unless that table is truncated in the same command (heap_truncate_check_FKs).
 * Divergence, by ruling (testing/divergences.ts `TRUNCATE_KEEPS_OLDER_SNAPSHOTS`): PostgreSQL's
 * TRUNCATE is not MVCC-safe (its docs: an older snapshot sees the table empty once it commits);
 * here a snapshot pinned before the truncate keeps reading the rows it saw.
 *
 * Generated: units (autocommit, or a transaction that commits, rolls back, or rolls back to a
 * savepoint taken mid-way) of statements (inserts, truncates of any subset of a parent, a child
 * whose enforced foreign key references the parent, and a lone table), with flushes and reopens
 * between, and a reader pinned before each unit. Rows match the model after every unit, for the
 * pinned reader, and after a reopen; storage audits clean and memory returns at close.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, TRUNCATE_STORAGE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MAX_LSN } from "../access/snapshot.js";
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
} from "../write/test-support.js";

vi.setConfig({ testTimeout: 600_000 });

/**
 * The open transaction holds staged rows of `tableId` it has not committed: a staged memtable of
 * the latest write state with rows no committed bound sees (one transaction is open at a time).
 */
function stagedPending(path: WritePathImpl, tableId: number): boolean {
  const view = path.state().tables.get(tableId);
  return (
    view?.memtables.some(
      (memtable) => memtable.staged !== null && memtable.visibleRows(MAX_LSN) < memtable.rowCount,
    ) === true
  );
}

/** The statement `autocommit` hands its callback (and `begin().statement()`'s interface). */
type Statement = Parameters<Parameters<typeof autocommit>[1]>[0];

const NAMES = ["parent", "child", "lone"] as const;
type Name = (typeof NAMES)[number];
type Model = Record<Name, number[]>;

const statementArb = fc.oneof(
  fc.record({
    kind: fc.constant("insert" as const),
    table: fc.constantFrom(...NAMES),
    rows: fc.integer({ min: 1, max: 12 }),
  }),
  fc.record({
    kind: fc.constant("truncate" as const),
    tables: fc.subarray([...NAMES], { minLength: 1 }),
  }),
);
const unitArb = fc.record({
  statements: fc.array(statementArb, { minLength: 1, maxLength: 4 }),
  mode: fc.constantFrom("autocommit", "commit", "rollback", "savepoint"),
  after: fc.constantFrom("none", "flush", "reopen"),
});
const caseArb = fc.record({
  memtableRows: fc.constantFrom(4, 64),
  units: fc.array(unitArb, { minLength: 2, maxLength: 7 }),
});

async function keys(path: WritePathImpl, ids: Record<Name, number>): Promise<Model> {
  const view = path.pin();
  try {
    return await read(view, ids);
  } finally {
    view.release();
  }
}

async function read(view: ReturnType<WritePathImpl["pin"]>, ids: Record<Name, number>) {
  const out = {} as Model;
  for (const name of NAMES)
    out[name] = (await rowsOf(view, ids[name])).map((row) => Number(row[0])).sort((a, b) => a - b);
  return out;
}

const sorted = (model: Model): Model =>
  Object.fromEntries(NAMES.map((name) => [name, [...model[name]].sort((a, b) => a - b)])) as Model;
const clone = (model: Model): Model =>
  Object.fromEntries(NAMES.map((name) => [name, [...model[name]]])) as Model;

for (const seed of seedsFor("next-truncate-storage", [0x7c01, 0x7c02]))
  it(`TRUNCATE replaces a table's storage transactionally (seed ${String(seed)})`, async () => {
    const reach = createReach("truncate storage", TRUNCATE_STORAGE_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        const h = new Harness("strict", "sim", c.memtableRows);
        let path = await h.open();
        let next = 1;
        try {
          const ids = {} as Record<Name, number>;
          for (const name of NAMES)
            await autocommit(path, async (st) => {
              const parentId = ids.parent;
              const table =
                name === "child"
                  ? tableInput("child", [column("id", INT, false), column("pid", INT)], {
                      foreignKeys: [
                        {
                          name: "child_parent",
                          columns: [1],
                          parentTableId: parentId,
                          parentIndexId: path.catalog.table(parentId)?.primaryKey ?? 0,
                          onDelete: "noAction",
                          enforced: true,
                        },
                      ],
                    } as never)
                  : tableInput(name, [column("id", INT, false), column("v", INT)]);
              ids[name] = (await st.changeCatalog({ kind: "createTable", table })).id ?? 0;
            });
          let model: Model = { parent: [], child: [], lone: [] };
          for (const unit of c.units) {
            const pinned = path.pin();
            const seen = sorted(model);
            const working = clone(model);
            const tx = unit.mode === "autocommit" ? null : await path.begin();
            let savepointModel: Model | null = null;
            let savepoint: ReturnType<NonNullable<typeof tx>["savepoint"]> | null = null;
            let truncated = false;
            const exact = {
              /** A truncate succeeded after the savepoint was taken (ROLLBACK TO undoes it). */
              afterSavepoint: false,
              /** A truncate discarded this transaction's staged rows of a table it truncated. */
              discardedStaging: false,
            };
            for (const [k, statement] of unit.statements.entries()) {
              if (
                tx !== null &&
                unit.mode === "savepoint" &&
                k === Math.floor(unit.statements.length / 2)
              ) {
                savepoint = tx.savepoint();
                savepointModel = clone(working);
              }
              const run = async (st: Statement) => {
                if (statement.kind === "insert") {
                  const parents = working.parent;
                  if (statement.table === "child" && parents.length === 0) return "skipped";
                  const rows = Array.from({ length: statement.rows }, () => next++);
                  const second =
                    statement.table === "child"
                      ? rows.map((_, r) => parents[r % parents.length] ?? 0)
                      : rows;
                  await st
                    .table(ids[statement.table])
                    .insert(batch(ints(rows), ints(second)), null);
                  return () => working[statement.table].push(...rows);
                }
                const staged =
                  tx !== null && statement.tables.some((name) => stagedPending(path, ids[name]));
                for (const name of statement.tables)
                  await st.changeCatalog({ kind: "truncateTable", tableId: ids[name] });
                return () => {
                  for (const name of statement.tables) working[name] = [];
                  if (staged) exact.discardedStaging = true;
                  if (savepoint !== null) exact.afterSavepoint = true;
                };
              };
              const apply = async (st: Statement) => {
                const result = await run(st);
                await st.end();
                return result;
              };
              // A truncate of the parent without the child is refused, and the statement undone.
              const refuses =
                statement.kind === "truncate" &&
                statement.tables.includes("parent") &&
                !statement.tables.includes("child");
              let outcome: unknown;
              try {
                if (tx === null) {
                  let result: unknown;
                  await autocommit(path, async (st) => {
                    result = await run(st);
                  });
                  outcome = result;
                } else {
                  const st = tx.statement({ rules });
                  try {
                    outcome = await apply(st);
                  } catch (error) {
                    st.rollback();
                    throw error;
                  }
                }
              } catch (error) {
                expect(refuses, `unexpected refusal ${String(error)}`).toBe(true);
                expect(error).toMatchObject({ sqlState: "0A000" });
                reach.reach("foreign key refusal");
                continue;
              }
              expect(refuses, "a parent truncated without its child is refused").toBe(false);
              if (typeof outcome === "function") (outcome as () => void)();
              if (statement.kind === "truncate") {
                truncated = true;
                if (statement.tables.includes("child") && statement.tables.includes("parent"))
                  reach.reach("parent with child");
                if (tx !== null) {
                  // A reader pinned now holds the swapped state: it reads through the pending
                  // truncate's link to the committed rows.
                  const during = path.pin();
                  expect(await read(during, ids), "a reader during the open truncate").toEqual(
                    seen,
                  );
                  during.release();
                  if (statement.tables.some((name) => seen[name].length > 0))
                    reach.reach("reader during an open truncate");
                }
              }
            }
            if (tx !== null) {
              // Inside its transaction, the transaction reads its own state.
              const own = tx.statement({ rules });
              expect(await read(own.current(), ids), "the transaction's own view").toEqual(
                sorted(working),
              );
              await own.end();
              if (unit.mode === "rollback") {
                tx.rollback();
                if (truncated) reach.reach("rolled back");
              } else {
                if (unit.mode === "savepoint" && savepoint !== null && savepointModel !== null) {
                  tx.rollbackTo(savepoint);
                  if (exact.afterSavepoint) reach.reach("savepoint undone");
                  model = savepointModel;
                } else model = working;
                await (
                  await tx.commit(null)
                ).durable;
                if (truncated) reach.reach("committed in a transaction");
              }
            } else {
              model = working;
              if (truncated) reach.reach("autocommit");
            }
            if (exact.discardedStaging) reach.reach("staged rows in a truncating transaction");
            // A reader pinned before the unit still sees what it saw (the divergence by ruling).
            expect(await read(pinned, ids), "the pinned reader").toEqual(seen);
            if (truncated && seen.parent.length + seen.child.length + seen.lone.length > 0)
              reach.reach("older snapshot keeps rows");
            pinned.release();
            expect(await keys(path, ids), "rows after the unit").toEqual(sorted(model));
            if (unit.after === "flush") {
              await path.quiesce();
              reach.reach("flushed");
            } else if (unit.after === "reopen") {
              path = await h.reopen();
              expect(await keys(path, ids), "rows after a reopen").toEqual(sorted(model));
              if (truncated) reach.reach("reopened after a truncate");
            }
          }
          await path.quiesce();
          await h.space.audit();
          path = await h.reopen();
          expect(await keys(path, ids), "rows at the end, reopened").toEqual(sorted(model));
          await h.space.audit();
        } finally {
          await h.close();
        }
        expect(h.governor.usedBytes, "everything returned at close").toBe(0);
      }),
      { seed, numRuns: 24, examples: PINNED.map((c) => [c]) },
    );
    reach.assertReached();
  });

type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

/**
 * The interactions whose credit is exact (#88 review: the savepoint and staging counters credited
 * any truncate of the unit): a transaction whose full memtables staged before it truncated that
 * table, committed and rolled back to a savepoint; and a truncate after the savepoint, undone.
 */
const PINNED: Case[] = [
  {
    memtableRows: 4,
    units: [
      {
        statements: [
          { kind: "insert", table: "lone", rows: 12 },
          { kind: "truncate", tables: ["lone"] },
          { kind: "insert", table: "lone", rows: 3 },
        ],
        mode: "commit",
        after: "reopen",
      },
      {
        statements: [{ kind: "insert", table: "lone", rows: 2 }],
        mode: "autocommit",
        after: "flush",
      },
    ],
  },
  {
    memtableRows: 4,
    units: [
      {
        statements: [{ kind: "insert", table: "lone", rows: 5 }],
        mode: "autocommit",
        after: "flush",
      },
      {
        statements: [
          { kind: "insert", table: "lone", rows: 12 },
          { kind: "insert", table: "lone", rows: 1 },
          { kind: "truncate", tables: ["lone"] },
          { kind: "insert", table: "lone", rows: 2 },
        ],
        mode: "savepoint",
        after: "reopen",
      },
    ],
  },
];

/**
 * A root published while a truncate is uncommitted (another table's flush, during the open
 * transaction) carries the table as committed: rolled back, the table is whole, and its storage
 * audits clean (no root ever named the empty table or dropped the old one's extents).
 */
it("a root published during an open truncate keeps the committed table", async () => {
  const h = new Harness("strict", "sim", 4);
  let path = await h.open();
  try {
    const ids: number[] = [];
    for (const name of ["kept", "busy"])
      await autocommit(path, async (st) => {
        ids.push(
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput(name, [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0,
        );
      });
    const [kept = 0, busy = 0] = ids;
    const rows = Array.from({ length: 20 }, (_, k) => k + 1);
    for (let k = 0; k < rows.length; k += 5) {
      const part = rows.slice(k, k + 5);
      await autocommit(path, (st) => st.table(kept).insert(batch(ints(part), ints(part)), null));
    }
    await path.quiesce();
    const publications = path.publications;
    // Committed rows of another table, waiting to flush.
    for (let k = 0; k < 3; k++)
      await autocommit(path, (st) =>
        st
          .table(busy)
          .insert(
            batch(
              ints([k * 10, k * 10 + 1, k * 10 + 2, k * 10 + 3, k * 10 + 4]),
              ints([1, 1, 1, 1, 1]),
            ),
            null,
          ),
      );
    const tx = await path.begin();
    const st = tx.statement({ rules });
    await st.changeCatalog({ kind: "truncateTable", tableId: kept });
    await st.end();
    await path.quiesce();
    expect(path.publications, "another table published a root meanwhile").toBeGreaterThan(
      publications,
    );
    await h.space.audit();
    tx.rollback();
    const view = path.pin();
    expect((await rowsOf(view, kept)).length).toBe(rows.length);
    view.release();
    path = await h.crash();
    const reopened = path.pin();
    expect((await rowsOf(reopened, kept)).length, "after a crash").toBe(rows.length);
    reopened.release();
    await path.quiesce();
    await h.space.audit();
  } finally {
    await h.close();
  }
});
