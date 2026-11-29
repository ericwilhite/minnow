/**
 * Index runs over wide keys (write/runs.ts "Stored form"; write/engine.ts `encodeDelta`). A run's
 * fences hold each block's first key, so a run of 2 KiB keys passes the 1 MiB blob cap after
 * about 500 blocks (about 1,000 entries), long before its entries would. A flush, a staging or an
 * index rebuild must then write the run in pieces (each after the first `continues` it, as a
 * merge's output does); before, it threw an untyped RangeError ("An index run has more blocks
 * than one run can index"), and since the memtable could not flush, every later write failed:
 * the database stayed unwritable.
 *
 * Generated histories: a table with a text column under a unique or non-unique index (keys of
 * 100 B to 4 KiB, distinct or a few popular ones), INSERT statements of 50 to 3,000 rows, DELETEs
 * and UPDATEs of ranges, under small memtables and merges of fan-in 2-4 (so flushes and merges
 * both split). After each history: every key's probe and the row count equal the model's; the
 * space audit; a reopen; the same checks; and one more write.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import type { RunRef } from "../format/manifest.js";
import { need } from "../write/bytes.js";
import { createReach, WIDE_INDEX_KEYS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { oracleRows, type NextRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";
import { compareBytes } from "../vector/varlen.js";

/** `sql` with each `repeat('c', n)` bound as a parameter (long literals stay out of the text). */
function bound(sql: string): [string, string[]] {
  const params: string[] = [];
  const text = sql.replace(/repeat\('([^']*)', (\d+)\)/g, (_m, ch: string, n: string) => {
    params.push(ch.repeat(Number(n)));
    return `$${String(params.length)}`;
  });
  return [text, params];
}

interface Case {
  readonly width: number;
  /** Distinct keys: one per row (null), or this many popular ones. */
  readonly popular: number | null;
  readonly unique: boolean;
  readonly statements: ReadonlyArray<
    | { readonly kind: "insert"; readonly rows: number }
    | { readonly kind: "delete"; readonly every: number }
    | { readonly kind: "update"; readonly every: number }
  >;
  readonly memtableRows: number;
  readonly fanIn: number;
  /** Create the index before the rows (a flush writes its runs) or after the first statement (an
   * index build over the stored rows writes them: write/snapshot-index.ts). */
  readonly indexFirst: boolean;
}

const caseArb: fc.Arbitrary<Case> = fc
  .record({
    width: fc.oneof(
      { weight: 3, arbitrary: fc.constantFrom(1200, 1600, 2000) },
      { weight: 1, arbitrary: fc.integer({ min: 100, max: 4000 }) },
    ),
    popular: fc.oneof(
      { weight: 2, arbitrary: fc.constant(null) },
      { weight: 1, arbitrary: fc.integer({ min: 1, max: 100 }) },
    ),
    unique: fc.boolean(),
    statements: fc.array(
      fc.oneof(
        {
          weight: 4,
          arbitrary: fc.record({
            kind: fc.constant("insert" as const),
            rows: fc.integer({ min: 50, max: 3000 }),
          }),
        },
        {
          weight: 1,
          arbitrary: fc.record({
            kind: fc.constant("delete" as const),
            every: fc.integer({ min: 2, max: 7 }),
          }),
        },
        {
          weight: 1,
          arbitrary: fc.record({
            kind: fc.constant("update" as const),
            every: fc.integer({ min: 2, max: 7 }),
          }),
        },
      ),
      { minLength: 2, maxLength: 6 },
    ),
    // A memtable of 4,096 rows of 2 KB keys holds fences of about 4 MiB: its flush splits.
    memtableRows: fc.constantFrom(256, 1024, 4096, 4096),
    fanIn: fc.integer({ min: 2, max: 4 }),
    indexFirst: fc.boolean(),
  })
  // A unique index needs distinct keys.
  .map((c) => (c.unique && c.popular !== null ? { ...c, unique: false } : c));

/** Row `id`'s key: its number (distinct) or its popular value, padded to `width`. */
const keyOf = (c: Case, id: number, generation: number) => {
  const head = `${String(c.popular === null ? id : id % c.popular)}:${String(generation)}:`;
  return head + "k".repeat(Math.max(0, c.width - head.length));
};

for (const seed of seedsFor("next-wide-index-keys", [0x5101, 0x5102]))
  it(`writes, merges, reopens and audits index runs of wide keys (seed ${String(seed)})`, async () => {
    const reach = createReach("wide index keys", WIDE_INDEX_KEYS_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        const core = new StorageCore(c.memtableRows, {
          merges: { fanIn: c.fanIn },
        });
        await core.open();
        try {
          const run = (sql: string) => {
            const [text, params] = bound(sql);
            return core.execute(text, params);
          };
          await run("CREATE TABLE r (id INT PRIMARY KEY, t TEXT)");
          const createIndex = () => run(`CREATE ${c.unique ? "UNIQUE " : ""}INDEX r_t ON r (t)`);
          if (c.indexFirst) await createIndex();
          // The model: each live row's key.
          const model = new Map<number, string>();
          let next = 1,
            generation = 0;
          let indexed = c.indexFirst;
          const observe = () => {
            if (!indexed) return;
            for (const list of runLists(core))
              for (const [k, ref] of list.entries()) {
                if (ref.continues !== true) continue;
                // A continuation follows its run's earlier piece, of its level, in key order
                // (format/manifest.ts RunRef.continues).
                const prior = list[k - 1];
                expect(prior?.level, "a continuation follows a piece of its level").toBe(ref.level);
                const p = need(prior);
                expect(
                  compareBytes(p.maxKey, 0, p.maxKey.length, ref.minKey, 0, ref.minKey.length),
                  "pieces in key order",
                ).toBeLessThanOrEqual(0);
              }
            const pieces = runsOf(core);
            if (pieces.some((ref) => ref.continues === true && ref.level === 0))
              reach.reach("flush split");
            if (pieces.some((ref) => ref.continues === true && ref.level > 0))
              reach.reach("merge split");
            if (pieces.some((ref) => ref.level > 0)) reach.reach("merged");
          };
          for (const statement of c.statements) {
            if (statement.kind === "insert") {
              const from = next,
                to = next + statement.rows - 1;
              next = to + 1;
              const head = c.popular === null ? "g::text" : `(g % ${String(c.popular)})::text`;
              const pad = Math.max(0, c.width - 16);
              await run(
                `INSERT INTO r SELECT g, ${head} || ':0:' || repeat('k', ${String(pad)}) FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`,
              );
              for (let id = from; id <= to; id++) {
                const h = `${String(c.popular === null ? id : id % c.popular)}:0:`;
                model.set(id, h + "k".repeat(pad));
              }
            } else if (statement.kind === "delete") {
              await run(`DELETE FROM r WHERE id % ${String(statement.every)} = 0`);
              for (const id of [...model.keys()]) if (id % statement.every === 0) model.delete(id);
              reach.reach("deleted");
            } else {
              generation += 1;
              const head = c.popular === null ? "id::text" : `(id % ${String(c.popular)})::text`;
              const pad = Math.max(0, c.width - 16);
              await run(
                `UPDATE r SET t = ${head} || ':${String(generation)}:' || repeat('k', ${String(pad)}) WHERE id % ${String(statement.every)} = 1`,
              );
              for (const id of model.keys())
                if (id % statement.every === 1) {
                  const h = `${String(c.popular === null ? id : id % c.popular)}:${String(generation)}:`;
                  model.set(id, h + "k".repeat(pad));
                }
              reach.reach("updated");
            }
            if (!indexed) {
              await createIndex();
              indexed = true;
              reach.reach("index built over rows");
            }
            observe();
          }
          void keyOf;
          observe();
          await core.harness.path.quiesce();
          observe();
          // Every merge succeeded: a run's pieces in the wrong order fail one (merge.ts "Sorted
          // merge input must be one continuation run"), which no read would see.
          const { mergeFailures, lastMergeFailure } = core.harness.path.maintenance;
          expect(mergeFailures, `merges failed: ${String(lastMergeFailure)}`).toBe(0);
          const check = async (when: string) => {
            const count = valuesOf(await run("SELECT count(*) AS n FROM r"))[0]?.[0];
            expect(Number(count), `${when}: row count`).toBe(model.size);
            // Every distinct key's probe through the index returns exactly its rows.
            const byKey = new Map<string, number[]>();
            for (const [id, key] of model) byKey.set(key, [...(byKey.get(key) ?? []), id]);
            const keys = [...byKey.keys()];
            const sample =
              keys.length <= 40
                ? keys
                : keys.filter((_, k) => k % Math.ceil(keys.length / 40) === 0);
            for (const key of sample) {
              const rows = valuesOf(
                await core.execute("SELECT id FROM r WHERE t = $1 ORDER BY id", [key]),
              );
              expect(
                rows.map((row) => Number(row[0])),
                `${when}: probe`,
              ).toEqual(need(byKey.get(key)));
            }
          };
          await check("written");
          if (c.width > 2048) reach.reach("keys past 2 KiB");
          if (c.popular !== null) reach.reach("popular keys");
          await core.harness.space.audit();
          await core.reopen();
          await check("reopened");
          await core.harness.space.audit();
          reach.reach("reopened and audited");
          // The write path still writes: one more row, and a key read back.
          await run(`INSERT INTO r VALUES (${String(next)}, 'z')`);
          expect(
            valuesOf(await run(`SELECT id FROM r WHERE t = 'z'`)).map((row) => Number(row[0])),
          ).toEqual([next]);
        } finally {
          await core.close().catch(() => undefined);
        }
      }),
      { seed, numRuns: 10 },
    );
    reach.assertReached();
  }, 600_000);

/** A statement's rows as value arrays. */
const valuesOf = (result: unknown): unknown[][] =>
  oracleRows(result as NextRows).map((row) => Object.values(row));

/** Each run list of table r's index r_t: the durable one, each staged and published one. */
function runLists(core: StorageCore): Array<readonly RunRef[]> {
  const path = core.harness.path;
  const def = need(path.catalog.tableByName("r"));
  const index = need(def.indexes.find((candidate) => candidate.name === "r_t"));
  const view = path.pin();
  try {
    const table = view.internalTable(def.id).tableView;
    return [
      table.runs.get(index.id) ?? [],
      ...table.memtables.map((memtable) => memtable.staged?.runs.get(index.id) ?? []),
      ...table.memtables.map((memtable) => memtable.published?.runs.get(index.id) ?? []),
    ];
  } finally {
    view.release();
  }
}

/** Every index run of table r's index r_t, durable and published (a pinned view). */
function runsOf(core: StorageCore): RunRef[] {
  const path = core.harness.path;
  const def = need(path.catalog.tableByName("r"));
  const index = need(def.indexes.find((candidate) => candidate.name === "r_t"));
  const view = path.pin();
  try {
    const table = view.internalTable(def.id).tableView;
    return [
      ...(table.runs.get(index.id) ?? []),
      ...table.memtables.flatMap((memtable) => [...(memtable.published?.runs.get(index.id) ?? [])]),
    ];
  } finally {
    view.release();
  }
}
