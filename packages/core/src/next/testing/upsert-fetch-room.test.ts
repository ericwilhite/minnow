/**
 * The memory an ON CONFLICT DO UPDATE that goes row by row reads a conflicting row with.
 *
 * Law (memory/README.md): a statement is refused memory only when the memory it may have is short.
 * The one-row scan of a flushed row takes its buffers, its directories and its pages from the
 * statement's pool, which holds only what one step was given; a refusal by the pool is a request
 * for a larger step, whichever of these it met.
 */
/* eslint-disable @typescript-eslint/unbound-method -- the spies call it with its receiver */
import { afterEach, expect, it, vi } from "vitest";
import { PointFetcher } from "../exec/point-fetch.js";
import { ParseBudgetError } from "../format/manifest-codec.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { PageBudgetError } from "../page/reader.js";
import { ReadDeniedError } from "../storage/extents.js";
import { MemoryBackend } from "../storage/memory-store.js";

const COLUMNS = 100;
const names = Array.from({ length: COLUMNS }, (_, i) => `c${String(i)}`);

let db: MinnowDatabase | null = null;
afterEach(async () => {
  vi.restoreAllMocks();
  await db?.close();
  db = null;
});

/** A flushed table of `rows` rows of `COLUMNS` texts and a stored generated column. */
async function table(rows: number, wide: number): Promise<MinnowDatabase> {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute(
    `CREATE TABLE t (id INT PRIMARY KEY, synced BOOLEAN, ${names.map((n) => `${n} TEXT`).join(", ")},
       g TEXT GENERATED ALWAYS AS (c0 || '-' || c1) STORED)`,
  );
  const values = names.map(
    (_, i) =>
      `CASE WHEN x % ${String(i + 3)} = 0 THEN repeat('a' || x, 1 + (x * ${String(i + 1)}) % ${String(wide)}) ELSE 'v' || x END`,
  );
  await db.execute(
    `INSERT INTO t (id, synced, ${names.join(", ")})
     SELECT x, x % 5 <> 0, ${values.join(", ")} FROM generate_series(1, ${String(rows)}) s(x)`,
  );
  await db.compact();
  return db;
}

const read = async (minnow: MinnowDatabase, sql: string) =>
  (await minnow.execute(sql)).rows() as unknown;

/** The `n`th change, of row `id`: every ninth of its texts is up to 3,000 characters long. */
const change = (id: number, n = 0) => ({
  id,
  synced: true,
  ...Object.fromEntries(
    names.map((name, c) => [
      name,
      `u${String(n)}`.padEnd((n + c) % 9 === 0 ? (n * c) % 3000 : 0, "n"),
    ]),
  ),
});

/** Upserts `changes` where the old row is synced; RETURNING makes it go row by row. */
async function upsert(minnow: MinnowDatabase, changes: ReadonlyArray<{ id: number }>) {
  const columns = ["id", "synced", ...names];
  await minnow.execute(
    `CREATE TABLE changes (id INT, synced BOOLEAN, ${names.map((n) => `${n} TEXT`).join(", ")})`,
  );
  await minnow.insert("changes", changes);
  return minnow.execute(
    `INSERT INTO t (${columns.join(", ")}) SELECT ${columns.join(", ")} FROM changes
     ON CONFLICT (id) DO UPDATE SET ${names.map((n) => `${n} = excluded.${n}`).join(", ")}
     WHERE t.synced RETURNING id`,
  );
}

it("updates rows whose pages take more than one step's room, reading each about once", async () => {
  const minnow = await table(500, 750);
  const fetch = vi.spyOn(PointFetcher.prototype, "fetch");
  const changes = Array.from({ length: 300 }, (_, n) => change(1 + ((n * 97) % 300), n));
  await upsert(minnow, changes);
  // The first row finds the room it takes in a few reads, and the rows after it start with that.
  expect(fetch.mock.calls.length).toBeGreaterThan(changes.length);
  expect(fetch.mock.calls.length).toBeLessThan(changes.length + 12);
  expect(await read(minnow, "SELECT id, c0, c7, g FROM t WHERE c0 LIKE 'u%' ORDER BY id")).toEqual(
    changes
      .filter(({ id }) => id % 5 !== 0)
      .sort((x, y) => x.id - y.id)
      .map((row: Record<string, unknown>) => ({
        id: row.id,
        c0: row.c0,
        c7: row.c7,
        g: `${String(row.c0)}-${String(row.c1)}`,
      })),
  );
}, 30000);

const refusals: ReadonlyArray<readonly [string, () => Error]> = [
  ["a reader's memory", () => new PageBudgetError(1693)],
  ["a page's read", () => new ReadDeniedError(31704)],
  ["a directory", () => new ParseBudgetError(46296)],
  [
    "the scan's buffers",
    () => new MemoryAdmissionError("table scan", 20481, 0, "has no room for one step."),
  ],
];

it.each(refusals)("reads a row again with more room when %s was refused", async (_, refusal) => {
  const minnow = await table(20, 10);
  const real = PointFetcher.prototype.fetch;
  let refused = 0;
  vi.spyOn(PointFetcher.prototype, "fetch").mockImplementation(function (
    this: PointFetcher,
    ...args
  ) {
    return refused++ === 0 ? Promise.reject(refusal()) : real.apply(this, args);
  });
  await upsert(minnow, [change(1), change(2)]);
  expect(refused).toBe(3);
  expect(await read(minnow, "SELECT id FROM t WHERE c0 LIKE 'u%' ORDER BY id")).toEqual([
    { id: 1 },
    { id: 2 },
  ]);
});

it("ends with 53200, and changes nothing, once no more room can be had", async () => {
  const minnow = await table(20, 10);
  vi.spyOn(PointFetcher.prototype, "fetch").mockImplementation(() =>
    Promise.reject(new ReadDeniedError(65536)),
  );
  await expect(upsert(minnow, [change(1), change(2)])).rejects.toMatchObject({
    sqlState: "53200",
  });
  vi.restoreAllMocks();
  expect(await read(minnow, "SELECT count(*) AS n FROM t WHERE c0 LIKE 'u%'")).toEqual([{ n: 0 }]);
});
