/**
 * Every kind of value an index build or a compaction copies out of a stored group
 * (write/rows.ts `gatherGroupColumn`), whose pages and large values are released after each chunk.
 *
 * Law: an index holds the stored key of every row, and a compaction changes no value (docs, SQL
 * limits; access/key-index.ts). That holds when memory for a read is refused and the read is
 * tried again, and a cancelled build leaves the table as it was.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { ChunkReader, PageBudgetError } from "../page/reader.js";
import type { StorageBackend } from "../storage/contract.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";

const ROWS = 9_000; // Three chunks of a build (4,096 rows).

/** Name, type and value of row `g`. Each is null in some rows; `big` is stored out of line. */
const COLUMNS: ReadonlyArray<readonly [name: string, type: string, value: string]> = [
  ["word", "TEXT", "CASE WHEN g % 11 = 0 THEN NULL ELSE 'word ' || (g % 9)::text END"],
  ["plain", "TEXT", "CASE WHEN g % 13 = 0 THEN NULL ELSE md5(g::text) END"],
  ["small", "NUMERIC(12,2)", "CASE WHEN g % 7 = 0 THEN NULL ELSE g * 1.25 END"],
  [
    "wide",
    "NUMERIC",
    `CASE WHEN g % 17 = 0 THEN NULL WHEN g % 19 = 0 THEN 'NaN'::numeric
          WHEN g % 23 = 0 THEN 'Infinity'::numeric
          ELSE (g::text || '00000000000000000000000.' || g::text)::numeric END`,
  ],
  ["real8", "DOUBLE PRECISION", "CASE WHEN g % 29 = 0 THEN 'NaN'::float8 ELSE g / 7.0::float8 END"],
  ["stamp", "TIMESTAMPTZ", "TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '1 minute'"],
  ["flag", "BOOLEAN", "CASE WHEN g % 5 = 0 THEN NULL ELSE g % 2 = 0 END"],
  // Columns no index can have: compaction copies them all the same.
  ["list", "INT[]", "CASE WHEN g % 6 = 0 THEN NULL ELSE ARRAY[g, NULL, g % 10] END"],
  ["doc", "JSONB", `CASE WHEN g % 8 = 0 THEN NULL ELSE ('{"n":' || g || ',"s":["x"]}')::jsonb END`],
  [
    "big",
    "TEXT",
    "CASE WHEN g % 1500 = 1 THEN md5(g::text) || repeat(chr(97 + g % 26), 400000) ELSE 'b' || g END",
  ],
];
const INDEXED = COLUMNS.filter(([name]) => !["list", "doc", "big"].includes(name)).map(
  ([name]) => name,
);
const NAMES = COLUMNS.map(([name]) => name).join(", ");
/** What each row must hold, worked out again from `g` instead of read from the table. */
const EXPECTED = `SELECT g AS id, ${COLUMNS.map(
  ([name, type, value]) => `(${value})::${type} AS ${name}`,
).join(", ")} FROM generate_series(1, ${String(ROWS)}) s(g)`;

async function seed(backend: StorageBackend): Promise<MinnowDatabase> {
  const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 128 * 1024 * 1024 });
  await db.execute(
    `CREATE TABLE t (id INT PRIMARY KEY, ${COLUMNS.map(([n, type]) => `${n} ${type}`).join(", ")})`,
  );
  await db.execute(`INSERT INTO t (id, ${NAMES}) ${EXPECTED}`);
  await db.compact();
  // Holes, so chunks copy chosen rows and not whole pages.
  await db.execute("DELETE FROM t WHERE id % 10 = 3 OR id BETWEEN 5000 AND 5300");
  return db;
}

const LIVE = "NOT (id % 10 = 3 OR id BETWEEN 5000 AND 5300)";

async function expectStored(db: MinnowDatabase): Promise<void> {
  const shown = `id, ${COLUMNS.map(([name]) =>
    name === "big" ? "length(big) || md5(big)" : `${name}::text`,
  ).join(", ")}`;
  const stored = (await db.query(`SELECT ${shown} FROM t ORDER BY id`)).tuples();
  const expected = (
    await db.query(`SELECT ${shown} FROM (${EXPECTED}) e WHERE ${LIVE} ORDER BY id`)
  ).tuples();
  expect(stored.length).toBeGreaterThan(7_000);
  expect(stored).toEqual(expected);
}

/**
 * Refuses memory to every third load, before it starts or once it has loaded, until `limit`
 * refusals. Returns how many there were.
 */
function refuseLoads(limit: number): { refused: number } {
  const seen = { refused: 0, calls: 0 };
  const wrap = (method: "load" | "loadValuesOf"): void => {
    const original = Reflect.get(ChunkReader.prototype, method) as (
      this: ChunkReader,
      ...args: unknown[]
    ) => void | Promise<void>;
    vi.spyOn(ChunkReader.prototype, method).mockImplementation(function (
      this: ChunkReader,
      ...args: unknown[]
    ) {
      const call = seen.calls++;
      if (call % 3 !== 1 || seen.refused >= limit) return original.apply(this, args);
      seen.refused++;
      if (call % 2 === 0) throw new PageBudgetError(1);
      return Promise.resolve(original.apply(this, args)).then(() => {
        throw new PageBudgetError(1);
      });
    });
  };
  wrap("load");
  wrap("loadValuesOf");
  return seen;
}

afterEach(() => {
  vi.restoreAllMocks();
});

it.each<[string, () => StorageBackend]>([
  ["memory", () => new MemoryBackend()],
  ["simulated", () => new SimBackend(new SimDisk())],
])(
  "every kind of value is indexed and compacted as stored (%s)",
  async (_name, makeBackend) => {
    const backend = makeBackend();
    let db = await seed(backend);
    try {
      for (const name of INDEXED) await db.execute(`CREATE INDEX t_${name} ON t (${name})`);
      expect((await db.checkIntegrity()).ok).toBe(true);
      await db.compact();
      await expectStored(db);
      expect((await db.checkIntegrity()).ok).toBe(true);
      await db.close();
      db = await MinnowDatabase.open({ backend, memoryLimitBytes: 128 * 1024 * 1024 });
      await expectStored(db);
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      await db.close();
    }
  },
  120_000,
);

it("a build whose reads are refused memory reads the same values again", async () => {
  const db = await seed(new MemoryBackend());
  try {
    for (const name of INDEXED) {
      const seen = refuseLoads(4);
      await db.execute(`CREATE INDEX t_${name} ON t (${name})`);
      vi.restoreAllMocks();
      expect(seen.refused, name).toBeGreaterThan(0);
    }
    expect((await db.checkIntegrity()).ok).toBe(true);
    await expectStored(db);
  } finally {
    await db.close();
  }
}, 120_000);

it("a build cancelled at any of its reads leaves the table as it was", async () => {
  const db = await seed(new MemoryBackend());
  try {
    let cancelled = 0;
    for (const at of [0, 1, 2, 4]) {
      const controller = new AbortController();
      const original = Reflect.get(ChunkReader.prototype, "loadValuesOf") as (
        this: ChunkReader,
        ...args: unknown[]
      ) => void | Promise<void>;
      let calls = 0;
      vi.spyOn(ChunkReader.prototype, "loadValuesOf").mockImplementation(function (
        this: ChunkReader,
        ...args: unknown[]
      ) {
        if (calls++ === at) controller.abort();
        return original.apply(this, args);
      });
      await db
        .execute("CREATE INDEX t_cut ON t (plain, wide)", [], { signal: controller.signal })
        .then(
          () => db.execute("DROP INDEX t_cut"),
          (error: unknown) => {
            expect(error).toMatchObject({ name: "AbortError" });
            cancelled++;
          },
        );
      vi.restoreAllMocks();
      expect(calls).toBeGreaterThan(at);
    }
    expect(cancelled).toBeGreaterThan(0);
    await db.execute("CREATE INDEX t_cut ON t (plain, wide)");
    expect((await db.checkIntegrity()).ok).toBe(true);
    await expectStored(db);
  } finally {
    await db.close();
  }
}, 120_000);
