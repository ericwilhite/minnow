/**
 * Plans of up to hundreds of operators over a few rows, each as the first query of a fresh
 * database and again as its second, at the default memory caps, at 2 GiB, and at caps a quarter
 * of a MiB apart just above each amount that the plan was seen to reserve.
 *
 * Laws (next/memory/README.md, "Execution admission"):
 * - A statement that runs alone at one cap runs at every larger one, also while its database still
 *   writes away the rows that it was just given.
 * - What a plan reserves for its speed alone is a small part of the cap; above that it reserves its
 *   least form. The exception is a plan whose joins read values that it makes: each keeps room for a
 *   value of 1 MiB until the plan does not fit, because a small one cannot ask for more.
 * - It takes that out of free memory, so the pages in the cache stay there.
 * - Memory that is held for good may grow between the sizing of a plan and its admission: the plan
 *   takes its least joins then, and is not refused. The room that its caller wants for the rows
 *   (exec/executor.ts `ResultRoom`) is granted once, and the refused reservation keeps none of it.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, WIDE_PLAN_CAPS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { type Grant, Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { oracleRows } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const MIB = 1024 * 1024;
const FROM = {
  "stored values alone": "a WHERE a.k <> 11 AND",
  "a condition over a made value": "a WHERE a.k::text <> 'x' AND",
  "a made value in the rows":
    "(SELECT id, k, repeat(name, 2) AS name FROM a OFFSET 0) a WHERE a.name <> 'x' AND",
} as const;
type Kind = keyof typeof FROM;

const wideSql = (kind: Kind, terms: number): string => {
  const parts = Array.from(
    { length: terms },
    (_, i) =>
      `(NOT EXISTS (SELECT 1 FROM l WHERE l.a = ${String(i)})
        OR EXISTS (SELECT 1 FROM l WHERE l.b = a.k AND l.a = ${String(i)}))`,
  );
  return `SELECT a.id, a.name FROM ${FROM[kind]} (${parts.join(" OR ")}) AND a.id = 7`;
};

/** What the statements since `clear` reserved for their buffers, the most of one plan. */
const reserved = {
  most: 0,
  clear(): void {
    this.most = 0;
  },
};
beforeAll(() => {
  /* eslint-disable @typescript-eslint/unbound-method -- called with their receiver below */
  const { tryAdmit, admitGroup } = Governor.prototype;
  /* eslint-enable @typescript-eslint/unbound-method */
  vi.spyOn(Governor.prototype, "tryAdmit").mockImplementation(function (this: Governor, options) {
    if (options.label.endsWith("fixed-buffers"))
      reserved.most = Math.max(reserved.most, options.minimumBytes);
    return tryAdmit.call(this, options);
  });
  vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (this: Governor, options) {
    const bytes = options.grants.reduce((sum, grant) => sum + grant.minimumBytes, 0);
    reserved.most = Math.max(reserved.most, bytes);
    return admitGroup.call(this, options);
  });
});
const reach = createReach("wide plans at every cap", WIDE_PLAN_CAPS_REACH);
afterAll(() => {
  vi.restoreAllMocks();
  reach.assertReached();
});

const load = async (db: MinnowDatabase, recent: number | null): Promise<void> => {
  await db.execute("CREATE TABLE a(id INTEGER PRIMARY KEY, k INTEGER, name TEXT)");
  await db.execute("CREATE TABLE l(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)");
  await db.execute("CREATE TABLE p(id INTEGER PRIMARY KEY, t TEXT)");
  await db.execute("INSERT INTO a SELECT g, g % 10, 'n' || g FROM generate_series(1, 50) s(g)");
  await db.execute("INSERT INTO l SELECT g, g % 7, g % 9 FROM generate_series(1, 100) s(g)");
  for (let from = 0; from < (recent ?? 0); from += 1000)
    await db.execute(
      `INSERT INTO p SELECT g, repeat('x', 1000) FROM generate_series(${String(from + 1)}, ${String(from + 1000)}) s(g)`,
    );
  if (recent === null) for (const tableName of ["a", "l", "p"]) await db.compact({ tableName });
};

interface Run {
  readonly cap: number;
  /** The first query of its database, or the same one again: what is held for good has grown. */
  readonly first: boolean;
  /** Rows, or null when the plan does not fit. */
  readonly rows: number | null;
  readonly reserved: number;
  /** Memory that the database holds for good beside it. */
  readonly held: number;
}

it.each(seedsFor("wide-plan-caps", [0x71d1, 0x71d2, 0x71d3, 0x71d4]))(
  "a wide plan runs at every cap above one that it runs at, and reserves its least (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          kind: fc.constantFrom(...(Object.keys(FROM) as Kind[])),
          terms: fc.integer({ min: 3, max: 60 }),
          /** Rows of a KB in another table, all still in memory; null when all rows are stored. */
          recent: fc.constantFrom(0, 3000, 6000, null),
        }),
        async ({ kind, terms, recent }) => {
          const sql = wideSql(kind, terms),
            runs: Run[] = [];
          const runAt = async (cap: number): Promise<void> => {
            const db = await MinnowDatabase.open({
              backend: new MemoryBackend(),
              memoryLimitBytes: Math.round(cap),
            });
            try {
              await load(db, recent);
              for (const first of [true, false]) {
                reserved.clear();
                let rows: number | null = null;
                try {
                  rows = (await db.query(sql)).rows().length;
                } catch (error) {
                  if (!(error instanceof MemoryAdmissionError && error.overCap)) throw error;
                }
                const held = (await db.memoryStats()).permanentBytes;
                runs.push({ cap, first, rows, reserved: reserved.most, held });
              }
            } finally {
              await db.close();
            }
          };
          for (const cap of [2048, 512, 256, 128, 64, 32]) await runAt(cap * MIB);
          const seen: number[] = [];
          for (const run of [...runs]) {
            if (run.rows === null) continue;
            const least = run.reserved + run.held;
            if (least < 24 * MIB || seen.some((other) => Math.abs(other - least) < MIB / 4))
              continue;
            seen.push(least);
            for (let step = 0; step <= 4; step++) await runAt(least + (step * MIB) / 4);
          }

          reach.beginHistory();
          reach.reach(kind);
          if (terms >= 50) reach.reach("hundreds of operators");
          reach.reach(recent === null ? "stored rows only" : "rows in memory");
          const served = runs.filter((run) => run.rows !== null),
            smallestCap = (first: boolean) =>
              Math.min(...served.filter((run) => run.first === first).map((run) => run.cap)),
            least = Math.min(...served.map((run) => run.reserved));
          expect(new Set(served.map((run) => run.rows)).size).toBe(1);
          for (const { cap, first, rows, reserved: bytes } of runs) {
            const where = `${String(terms)} terms, ${kind}, at ${(cap / MIB).toFixed(2)} MiB, ${first ? "first" : "second"}`;
            if (rows === null) {
              expect(cap, `${where}: refused`).toBeLessThan(smallestCap(first));
              reach.reach("refused at the smaller caps");
              continue;
            }
            if (cap > 512 * MIB) reach.reach("a cap above 512 MiB");
            if (kind === "a made value in the rows") continue;
            expect(bytes, `${where}: reserved`).toBeLessThanOrEqual(
              Math.max(cap / 16, least * 1.1),
            );
            if (bytes > least * 1.1) reach.reach("more than its least with memory free");
          }
        },
      ),
      { seed, numRuns: 3, endOnFailure: true },
    );
  },
);

it.each(seedsFor("wide-plan-drift", [0x71e1, 0x71e2]))(
  "a plan that no longer fits when it is admitted takes its least joins (seed %i)",
  async (seed) => {
    const core = await new StorageCore().open();
    for (const sql of [
      "CREATE TABLE a(id INTEGER PRIMARY KEY, k INTEGER, name TEXT)",
      "CREATE TABLE l(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
      "INSERT INTO a SELECT g, g % 10, 'n' || g FROM generate_series(1, 50) s(g)",
      "INSERT INTO l SELECT g, g % 7, g % 9 FROM generate_series(1, 100) s(g)",
    ])
      await core.execute(sql);
    let wanted = 0;
    const rooms: Grant[] = [];
    const prepare = core.executor.prepare.bind(core.executor);
    core.executor.prepare = (plan) => {
      const prepared = prepare(plan);
      const resultRoom = { bytes: wanted, granted: (room: Grant) => void rooms.push(room) };
      return {
        ...prepared,
        execute: (request) => prepared.execute(wanted === 0 ? request : { ...request, resultRoom }),
      };
    };
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const { reserve } = QueryRuntime.prototype;
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 8, max: 20 }),
          fc.integer({ min: 64, max: 128 }),
          fc.integer({ min: 1, max: MIB }),
          fc.constantFrom(0, 4 * MIB),
          async (terms, cap, short, room) => {
            wanted = room;
            rooms.length = 0;
            const governor = new Governor(cap * MIB);
            const held = await governor.admit({
              label: "held for good",
              minimumBytes: 0,
              spillable: true,
            });
            const unregister = governor.registerPermanent(() => held.held, "held for good", held);
            let grown = false;
            const spy = vi.spyOn(QueryRuntime.prototype, "reserve").mockImplementation(function (
              this: QueryRuntime,
              entries,
            ) {
              const free = governor.capBytes - governor.usedBytes,
                needed = this.requiredBytes(entries);
              if (!grown) {
                grown = true;
                // It leaves `short` bytes less than what the plan was sized for.
                expect(held.tryGrow(free - needed + short)).toBe(true);
              }
              return reserve.call(this, entries);
            });
            try {
              const sql = wideSql("a made value in the rows", terms);
              const result = await core.execute(sql, [], undefined, governor);
              expect(grown).toBe(true);
              expect(oracleRows(result as Parameters<typeof oracleRows>[0])).toHaveLength(1);
              expect(rooms).toHaveLength(room === 0 ? 0 : 1);
              for (const granted of rooms) granted.close();
            } finally {
              spy.mockRestore();
              unregister();
              held.close();
            }
            expect(governor.usedBytes).toBe(0);
          },
        ),
        { seed, numRuns: 12, endOnFailure: true },
      );
    } finally {
      await core.close();
    }
  },
);

/** Random text, which does not compress: the table takes as much of the cache as its rows. */
const letter = (byte: number): number => 32 + (byte % 95);

it("a query of a few rows leaves the pages that others read in the cache", async () => {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 128 * MIB,
  });
  try {
    await load(db, null);
    await db.execute("CREATE TABLE pages(id INTEGER PRIMARY KEY, t TEXT)");
    for (let from = 0; from < 50_000; from += 5000)
      await db.insert(
        "pages",
        Array.from({ length: 5000 }, (_, i) => ({
          id: from + i,
          t: String.fromCharCode(...crypto.getRandomValues(new Uint8Array(1000)).map(letter)),
        })),
      );
    await db.compact({ tableName: "pages" });
    await db.query("SELECT count(*) FROM pages WHERE t = 'x'");
    const warm = (await db.memoryStats()).cacheResidentBytes;
    expect(warm).toBeGreaterThan(40 * MIB);
    for (const kind of ["stored values alone", "a condition over a made value"] as const)
      for (const terms of [5, 15, 30]) {
        await db.query(wideSql(kind, terms));
        const { cacheResidentBytes } = await db.memoryStats();
        expect(cacheResidentBytes, `${String(terms)} terms, ${kind}`).toBeGreaterThanOrEqual(warm);
      }
  } finally {
    await db.close();
  }
});
