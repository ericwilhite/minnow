/**
 * What a query costs in IndexedDB transactions, cold and repeated, over the simulated IndexedDB.
 *
 * Law: the work a query does per platform transaction. A transaction costs a browser about the
 * same whatever little it reads, so a query's transactions must follow the bytes it needs (one per
 * MiB or so, and a few for metadata), never its pages or its columns. The rows are checked against
 * the inserted input. Counts, not times: a wall-clock limit would only measure the machine. The same
 * law holds under a small cap, where a scan decodes few rows at a time: how far it reads ahead
 * follows the memory that is free, not the size of its batches. The clock stands still, so no scan
 * pauses in the middle of a read interval: a pause costs a few reads more, on a busy machine only.
 */
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";

const MiB = 1 << 20;

beforeAll(() => {
  vi.spyOn(performance, "now").mockReturnValue(1);
});
afterAll(() => {
  vi.restoreAllMocks();
});

/** A store on one simulated disk whose transactions are counted. */
class Counted {
  transactions = 0;
  readonly #disk = new SimDisk();
  readonly #locks = new SimLocks();
  open(memoryLimitBytes: number): Promise<MinnowDatabase> {
    return MinnowDatabase.open({
      memoryLimitBytes,
      backend: createIndexedDbBackend({
        name: "cold",
        locks: this.#locks,
        database: () => Promise.resolve(simIndexedDb(this.#disk)),
        observe: () => {
          this.transactions += 1;
          return () => undefined;
        },
      }),
    });
  }
  async count<T>(work: () => Promise<T>): Promise<{ value: T; transactions: number }> {
    const before = this.transactions;
    const value = await work();
    return { value, transactions: this.transactions - before };
  }
}

const key = (id: number, seed: number): number => (Math.imul(id + seed, 7919) >>> 0) % 100_000;
/** Unique and barely compressible, or prose that compaction stores as gzip pages. */
function padOf(id: number, compressible: boolean): string {
  if (compressible)
    return `row ${String(id)} lorem ipsum dolor sit amet `.repeat(40).slice(0, 1200);
  let out = "";
  for (let h = id + 1; out.length < 1200;) {
    h = Math.imul(h ^ (h >>> 15), 2654435761) + out.length;
    out += (h >>> 0).toString(36);
  }
  return out.slice(0, 1200);
}

it.each(
  seedsFor("next-cold-read-transactions", [11]).flatMap((seed) => [
    { seed, compressible: true },
    { seed, compressible: false },
  ]),
)(
  "reads a compacted table in tens of transactions, not one per page (seed $seed, gzip $compressible)",
  async ({ seed, compressible }) => {
    const rows = 8000;
    const store = new Counted();
    const input = Array.from({ length: rows }, (_, id) => ({
      id,
      k: key(id, seed),
      pad: padOf(id, compressible),
    }));
    const live = compressible ? input.filter(({ id }) => id % 4 !== 0) : input;
    const load = await store.open(256 * MiB);
    await load.execute("CREATE TABLE w (id INT PRIMARY KEY, k INT NOT NULL, pad TEXT NOT NULL)");
    for (let at = 0; at < rows; at += 4000) await load.insert("w", input.slice(at, at + 4000));
    if (compressible) await load.execute("DELETE FROM w WHERE id % 4 = 0");
    await load.compact();
    await load.close();

    const sorted = [...live].sort((a, b) => a.k - b.k || a.id - b.id);
    const top20 = sorted.slice(0, 20);
    const queries = [
      ["SELECT id, k, pad FROM w ORDER BY k, id LIMIT 20", top20],
      ["SELECT id, k, pad FROM w WHERE k < 1000 ORDER BY id", live.filter(({ k }) => k < 1000)],
      [
        "SELECT id FROM w WHERE pad LIKE '%7%'",
        live.filter(({ pad }) => pad.includes("7")).map(({ id }) => ({ id })),
      ],
      ["SELECT id, k, pad FROM w ORDER BY k, id", sorted],
    ] as const;
    const top20Limit: Readonly<Record<number, number>> = { 48: 20, 32: 45, 28: 50 };
    for (const cap of [256, 64, 48, 32, 28])
      for (const [sql, expected] of queries) {
        const db = await store.open(cap * MiB);
        try {
          const cold = await store.count(async () => (await db.query(sql)).rows());
          expect(cold.value, `${String(cap)} MiB: ${sql}`).toEqual(expected);
          // A full sort of 10 MB under a small cap spills; its runs are not this law's subject.
          const spills = expected === sorted && cap < 256;
          if (!spills) {
            const limit = expected === top20 ? (top20Limit[cap] ?? 60) : 60;
            expect(cold.transactions, `${String(cap)} MiB: ${sql}`).toBeLessThanOrEqual(limit);
          }
          if (cap !== 256) continue;
          // What the first run read, sizing included, is served from the cache.
          const warm = await store.count(async () => (await db.query(sql)).rows());
          expect(warm.value).toEqual(expected);
          expect(warm.transactions, `again: ${sql}`).toBeLessThanOrEqual(2);
        } finally {
          await db.close();
        }
      }
  },
  300_000,
);

it.each(seedsFor("next-cold-wide-transactions", [23]))(
  "reads a wide table's groups in a few transactions each, not one per column (seed %i)",
  async (seed) => {
    // Enough bytes that the insert is flushed to stored groups, not left in the memtable.
    const columns = 200;
    const rows = 12_000;
    const store = new Counted();
    const names = Array.from({ length: columns }, (_, c) => `c${String(c)}`);
    const cell = (row: number, c: number): number | string =>
      c % 2 === 1
        ? `v${String((row * (c + 1)) % 50)}`
        : (Math.imul(row + seed, 31 * c + 7) >>> 0) % 1e6;
    const load = await store.open(256 * MiB);
    await load.execute(
      `CREATE TABLE wide (id INT PRIMARY KEY, ${names
        .map((name, c) => `${name} ${c % 2 === 1 ? "TEXT" : "INT"} NOT NULL`)
        .join(", ")})`,
    );
    const input = Array.from({ length: rows }, (_, id) =>
      Object.fromEntries<number | string>([
        ["id", id],
        ...names.map((name, c): [string, number | string] => [name, cell(id, c)]),
      ]),
    );
    await load.insert("wide", input);
    await load.close();

    const top = [...input]
      .sort((a, b) => Number(b.c0) - Number(a.c0) || Number(a.id) - Number(b.id))
      .slice(0, 30);
    const queries = [
      ["SELECT * FROM wide LIMIT 50", input.slice(0, 50)],
      ["SELECT * FROM wide WHERE id = 7000", input.slice(7000, 7001)],
      ["SELECT * FROM wide ORDER BY c0 DESC, id LIMIT 30", top],
      ["SELECT * FROM wide", input],
    ] as const;
    for (const cap of [256, 32])
      for (const [sql, expected] of queries) {
        // A cap that cannot keep 200 parsed directories beside the statement reads them again for
        // the scan. The full-width sort and scan need more than it at once.
        if (cap === 32 && (expected === top || expected === input)) continue;
        const db = await store.open(cap * MiB);
        try {
          const label = `${String(cap)} MiB: ${sql}`;
          const cold = await store.count(async () => (await db.query(sql)).rows());
          expect(cold.value, label).toEqual(expected);
          expect(cold.transactions, label).toBeGreaterThan(0);
          expect(cold.transactions, label).toBeLessThanOrEqual(60);
          if (cap !== 256) continue;
          const warm = await store.count(async () => (await db.query(sql)).rows());
          expect(warm.value, label).toEqual(expected);
          // The winners' payload pages of a top-N are kept too: reading them again costs more.
          expect(warm.transactions, `again: ${label}`).toBeLessThanOrEqual(2);
        } finally {
          await db.close();
        }
      }
  },
  300_000,
);

/**
 * Law: a statement is refused only when what it needs does not fit. Bounding a value by its page
 * (here a dictionary of nearly 1 MiB) saves the read, but near the cap the planner must measure
 * the values before it refuses, or a statement that used to run would stop running.
 */
it("measures values rather than refuse a statement that fits", async () => {
  const columns = 12;
  const rows = 6000;
  const store = new Counted();
  const words = Array.from({ length: 1500 }, (_, k) => padOf(k, false).slice(0, 600));
  const input = Array.from({ length: rows }, (_, id) =>
    Object.fromEntries<number | string>([
      ["id", id],
      ...Array.from({ length: columns }, (_, c): [string, string] => [
        `t${String(c)}`,
        words[(id * (c + 3) + c) % words.length] ?? "",
      ]),
    ]),
  );
  const keys = Array.from({ length: columns }, (_, c) => `t${String(c)}`);
  const load = await store.open(256 * MiB);
  await load.execute(
    `CREATE TABLE d (id INT PRIMARY KEY, ${keys.map((key) => `${key} TEXT NOT NULL`).join(", ")})`,
  );
  for (let at = 0; at < rows; at += 2000) await load.insert("d", input.slice(at, at + 2000));
  await load.compact();
  await load.close();

  const order = (a: Record<string, unknown>, b: Record<string, unknown>): number => {
    for (const key of [...keys, "id"]) {
      const [left, right] = [a[key] as string | number, b[key] as string | number];
      if (left !== right) return left < right ? -1 : 1;
    }
    return 0;
  };
  const expected = [...input]
    .sort(order)
    .slice(0, 5)
    .map(({ id }) => ({ id }));
  const db = await store.open(28 * MiB);
  try {
    const sql = `SELECT id FROM d ORDER BY ${keys.join(", ")}, id LIMIT 5`;
    expect((await db.query(sql)).rows()).toEqual(expected);
  } finally {
    await db.close();
  }
}, 300_000);
