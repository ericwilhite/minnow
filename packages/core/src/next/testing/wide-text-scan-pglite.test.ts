/**
 * Scans of wide text under small memory caps, against PostgreSQL (PGlite).
 *
 * Law: a scan returns PostgreSQL's rows whenever one step of it fits the cap, and otherwise ends
 * with SQLSTATE 53200. A scan is admitted for the pages of one read interval
 * (page/read-bounds.ts); it may hold several intervals' pages at once to fill a batch, but that is
 * optional, so a refusal there means smaller batches and never a failed statement.
 *
 * Generated: the text (repetitive, distinct, few values), rows per insert, deleted rows,
 * settled rows or segments as they were written, pushed and residual predicates, what is projected, ORDER BY and
 * LIMIT, and the cap. The second campaign mixes in values of several megabytes, whose one step may
 * truly not fit.
 *
 * Limits: one statement at a time, each under a governor of its own, over the in-memory backend.
 * What the scan met is seen at its reads; that it then held one interval at a time is not. No
 * generated history found a read refused with no smaller step left (admission covers one), so the
 * last test makes every read refused; the scan's own last refusals are exec/table-scan.test.ts's.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { createReach, WIDE_TEXT_SCAN_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ReadStep } from "../exec/read-step.js";
import { Governor, ReadStepBoundaryError } from "../memory/governor.js";
import { readRefused } from "../page/read-ahead.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 180_000 });

const MB = 1024 * 1024;
const reach = createReach("wide text scans", WIDE_TEXT_SCAN_REACH);
afterAll(() => {
  reach.assertReached();
});

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());

/** Finished reads the scan's own memory refused, in the running statement. */
let refused = 0;
/** Makes every finished read end so: refused with these bytes, or null for a protocol violation. */
let refuse: { bytes: number | null } | null = null;
beforeEach(() => {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const { reader } = ReadStep.prototype;
  vi.spyOn(ReadStep.prototype, "reader").mockImplementation(function (this: ReadStep, ...args) {
    const made = reader.apply(this, args);
    return {
      ...made,
      read: async (...read) => {
        try {
          if (refuse !== null) throw new ReadStepBoundaryError(refuse.bytes);
          return await made.read(...read);
        } catch (error) {
          if (readRefused(error)) refused++;
          throw error;
        }
      },
    };
  });
});
afterEach(() => {
  refuse = null;
  vi.restoreAllMocks();
});

/** About 1 KB each: long runs of one letter, distinct digests, or 50 values shared by all rows. */
const TEXTS = [
  "md5(g::text) || repeat('w', 900 + g % 90)",
  "md5(g::text) || md5((g + 1)::text) || repeat(md5((g * 11)::text), 28)",
  "repeat(md5((g % 50)::text), 32)",
] as const;

class History {
  readonly #random: () => number;
  core!: StorageCore;
  constructor(seed: number) {
    this.#random = mulberry32(seed);
  }
  pick(n: number): number {
    return Math.floor(this.#random() * n);
  }
  of<T>(values: readonly [T, ...T[]]): T {
    return values[this.pick(values.length)] ?? values[0];
  }
  async both(sql: string): Promise<void> {
    await pg.exec(sql);
    await this.core.execute(sql);
  }
  /** The rows of `sql` under `mebibytes`, or the SQLSTATE that refused them. */
  async run(sql: string, mebibytes: number): Promise<string[] | "53200"> {
    refused = 0;
    try {
      const result = await this.core.execute(sql, [], undefined, new Governor(mebibytes * MB));
      return lines(rowsOf(result), sql);
    } catch (error) {
      if (error instanceof Error && "sqlState" in error && error.sqlState === "53200")
        return "53200";
      throw new Error(`${sql} at ${String(mebibytes)} MB`, { cause: error });
    }
  }
}

function rowsOf(result: Awaited<ReturnType<StorageCore["execute"]>>): object[] {
  if (!("batches" in result)) throw new Error("no rows");
  return oracleRows(result);
}

/** Rows as text: in order when the statement orders them, sorted here when it does not. */
function lines(rows: readonly object[], sql: string): string[] {
  const text = rows.map((row) => Object.values(row).map(String).join("|"));
  return sql.includes("ORDER BY") ? text : text.sort();
}
async function expected(sql: string): Promise<string[]> {
  return lines((await pg.query<object>(sql)).rows, sql);
}

/** Rows compared by line: a mismatch names the first one, not kilobytes of text. */
function expectRows(actual: string[] | "53200", wanted: string[], what: string): void {
  if (actual === "53200") throw new Error(`${what}: refused with 53200`);
  const at = wanted.findIndex((line, i) => actual[i] !== line);
  expect(
    { rows: actual.length, first: actual[at]?.slice(0, 80) },
    `${what}: row ${String(at)}`,
  ).toEqual({ rows: wanted.length, first: wanted[at]?.slice(0, 80) });
  expect(at, what).toBe(-1);
}

describe("scans of wide text under a small memory cap", () => {
  it.each(seedsFor("wide-text-scan", [11, 12, 13, 14, 15, 16, 17, 18, 19, 20]))(
    "return PostgreSQL's rows (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const h = new History(seed);
      // A small memtable leaves segments as they were written; the default keeps these rows in memory.
      const memtableRows = h.of([undefined, 700, 3_000, 3_000]);
      h.core = await new StorageCore(memtableRows).open();
      const rows = 2_000 + h.pick(5_000);
      const step = h.of([400, 1_500, 6_000]);
      const text = h.of(TEXTS);
      await pg.exec("DROP TABLE IF EXISTS t");
      await h.both("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT)");
      for (let at = 1; at <= rows; at += step)
        await h.both(
          `INSERT INTO t SELECT g, (g * 7919) % 1000, ${text}
           FROM generate_series(${String(at)}, ${String(Math.min(rows, at + step - 1))}) AS s(g)`,
        );
      const deleted = h.pick(2) === 0;
      if (deleted) await h.both(`DELETE FROM t WHERE id % ${String(3 + h.pick(20))} = 0`);
      const settled = memtableRows === undefined || h.pick(3) === 0;
      if (settled) await h.core.harness.path.recycleLog();
      for (let n = 0; n < 24; n++) {
        const width = h.of([1, 5, 30, 100, 400]);
        const from = h.pick(1_000);
        const predicate = h.of([
          `a >= ${String(from)} AND a < ${String(from + width)}`,
          `a < ${String(width)} AND b >= '8'`,
          `a IN (${String(from)}, ${String(from + 1)}, ${String(from + 2)})`,
          `id > ${String(h.pick(rows))} AND a < ${String(width)}`,
          "b > 'f'",
          `a < ${String(width)} AND length(b) % 3 <> 0`,
        ]);
        const projected = h.of(["id, b", "count(length(b)) AS n", "id, length(b) AS n", "id"]);
        const counts = projected.startsWith("count");
        const tail = counts
          ? ""
          : h.of(["", " ORDER BY b, id", ` ORDER BY id LIMIT ${String(1 + h.pick(300))}`]);
        const sql = `SELECT ${projected} FROM t WHERE ${predicate}${tail}`;
        const mebibytes = h.of([6, 8, 12, 16, 24, 32]);
        const wanted = await expected(sql);
        // A scan reads several intervals at once only while they come fast. Without a clock they do
        // on any machine.
        const clock = n % 2 === 0 ? vi.spyOn(performance, "now").mockReturnValue(0) : null;
        for (const ends of [false, true]) {
          h.core.endsByItself = ends;
          expectRows(
            await h.run(sql, mebibytes),
            wanted,
            `${sql} (${String(mebibytes)} MB, ${ends ? "ends by itself" : "a cursor"})`,
          );
          if (refused === 0) continue;
          reach.reach("a finished read refused");
          reach.reach(ends ? "refused in a query that ends by itself" : "refused in a cursor");
          reach.reach(settled ? "refused over settled rows" : "refused over segments as written");
          if (deleted) reach.reach("refused beside deleted rows");
          if (counts) reach.reach("refused under an aggregate");
          if (projected === "id, b") reach.reach("refused with the text projected");
          if (tail.includes("BY b")) reach.reach("refused under a sort");
          if (tail.includes("LIMIT")) reach.reach("refused under a LIMIT");
        }
        clock?.mockRestore();
      }
      await h.core.close();
    },
  );

  it.each(seedsFor("huge-text-scan", [21, 22, 23]))(
    "return PostgreSQL's rows or 53200 when one value may not fit (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const h = new History(seed);
      h.core = await new StorageCore().open();
      const rows = 300 + h.pick(900);
      const every = 150 + h.pick(300);
      const huge = (1 + h.pick(12)) * 256 * 1024;
      await pg.exec("DROP TABLE IF EXISTS t");
      await h.both("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT)");
      await h.both(
        `INSERT INTO t SELECT g, (g * 7919) % 1000,
           md5(g::text) || repeat('w', CASE WHEN g % ${String(every)} = 0 THEN ${String(huge)} ELSE 900 END)
         FROM generate_series(1, ${String(rows)}) AS s(g)`,
      );
      if (h.pick(3) > 0) await h.core.harness.path.recycleLog();
      for (let n = 0; n < 12; n++) {
        const sql = `SELECT ${h.of(["id, length(b) AS n", "count(length(b)) AS n", "id, b"])} FROM t WHERE ${h.of(
          [
            `a < ${String(h.of([30, 400, 1_000]))}`,
            "b > '8'",
            `a < 700 AND length(b) > ${String(h.of([100, 5_000]))}`,
          ],
        )}`;
        const mebibytes = h.of([3, 5, 8, 12, 24]);
        const actual = await h.run(sql, mebibytes);
        if (actual === "53200") {
          reach.reach("one step refused with 53200");
          continue;
        }
        expectRows(actual, await expected(sql), `${sql} (${String(mebibytes)} MB)`);
        if (huge > 512 * 1024) reach.reach("read values of a megabyte");
      }
      await h.core.close();
    },
  );

  it("ends with 53200 when no read fits, and never hides a broken read protocol", async () => {
    const core = await new StorageCore().open();
    await core.execute("CREATE TABLE t (id INT PRIMARY KEY, b TEXT)");
    await core.execute(
      "INSERT INTO t SELECT g, repeat('w', 900) || g FROM generate_series(1, 3000) AS s(g)",
    );
    await core.harness.path.recycleLog();
    const run = () =>
      core.execute("SELECT id FROM t WHERE b > 'w'", [], undefined, new Governor(32 * MB));
    refuse = { bytes: 70_000 };
    await expect(run()).rejects.toMatchObject({ sqlState: "53200" });
    refuse = { bytes: null };
    await expect(run()).rejects.toBeInstanceOf(ReadStepBoundaryError);
    refuse = null;
    expect(rowsOf(await run())).toHaveLength(3_000);
    await core.close();
  });
});
