/**
 * Scratch I/O of a query that does not fit its memory. Law: spilling is block I/O. A row goes to
 * scratch a bounded number of times (partition and merge passes shrink the rest by a factor each),
 * and rows travel in pages, so both the bytes and the number of scratch operations follow the
 * bytes of the input and not its rows. On IndexedDB every operation is a transaction: one or more
 * per row made a sort or a join of a few megabytes take minutes.
 *
 * A query that does fit stays off the disk altogether (docs, engine/memory, "Automatic spilling to
 * storage": it spills when it needs more than the cap). What the write path keeps for its next
 * statement while it is idle does not count against it.
 *
 * Counted on the OPFS backend's files, so no clock is involved.
 */
// eslint-disable-next-line no-restricted-imports -- the expected answers need md5, not the engine's.
import { createHash } from "node:crypto";
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, SPILL_COST_REACH } from "../../testing/reach.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { FastSimDisk } from "../storage/fast-sim-disk.test-support.js";
import { createOpfsBackend, type OpfsDirectoryLike } from "../storage/opfs.js";
import { SimLocks } from "../storage/sim-disk.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

/** The scratch files' operations and bytes since `clear`. */
class ScratchCount {
  operations = 0;
  written = 0;
  clear(): void {
    this.operations = 0;
    this.written = 0;
  }
  directory(disk: FastSimDisk): OpfsDirectoryLike {
    return {
      getFileHandle: (name, options) => {
        if (options?.create !== true && !disk.files.has(name))
          return Promise.reject(new DOMException("no file", "NotFoundError"));
        return Promise.resolve({
          createSyncAccessHandle: () => {
            const file = disk.open(name, options?.create === true);
            if (!name.includes("spill")) return Promise.resolve(file);
            const read = file.read.bind(file),
              write = file.write.bind(file);
            file.read = (target, at) => {
              this.operations++;
              return read(target, at);
            };
            file.write = (bytes, at) => {
              this.operations++;
              this.written += bytes.length;
              return write(bytes, at);
            };
            return Promise.resolve(file);
          },
        });
      },
    };
  }
}

const md5 = (id: number): string => createHash("md5").update(String(id)).digest("hex");

interface Shape {
  readonly sql: string;
  /** The answer, given the rows and how often each repeats its hash. */
  readonly expected: (rows: number, repeats: number) => Record<string, unknown>;
}
const sum = (rows: number): number => (rows * (rows + 1)) / 2;
/** Every shape's rows are different, so each keeps all of them; sums show a lost or doubled one. */
const SHAPES: Record<
  Exclude<
    (typeof SPILL_COST_REACH)[number],
    "settled load" | "right after the load" | "wide rows" | "narrow rows" | "fits in memory"
  >,
  Shape
> = {
  "GROUP BY": {
    sql: "SELECT count(*)::int c, sum(s)::float8 s FROM (SELECT pad||id::text p, sum(id) s FROM t GROUP BY 1) q",
    expected: (rows) => ({ c: rows, s: sum(rows) }),
  },
  DISTINCT: {
    sql: "SELECT count(*)::int c, sum(length(p))::float8 s FROM (SELECT DISTINCT pad||id::text p FROM t) q",
    expected: (rows, repeats) => {
      let digits = 0;
      for (let id = 1; id <= rows; id++) digits += String(id).length;
      return { c: rows, s: rows * 32 * repeats + digits };
    },
  },
  "ORDER BY": {
    sql: "SELECT count(*)::int c, sum(id)::float8 s, max(length(pad)) m FROM (SELECT id,pad FROM t ORDER BY pad||id::text,id OFFSET 1) q",
    expected: (rows, repeats) => {
      let first = 1;
      for (let id = 2; id <= rows; id++) if (md5(id) < md5(first)) first = id;
      return { c: rows - 1, s: sum(rows) - first, m: 32 * repeats };
    },
  },
  join: {
    sql: "SELECT count(*)::int c, sum(b.id)::float8 s, max(length(b.pad)) m FROM t a JOIN t b ON a.pad||a.id::text=b.pad||b.id::text",
    expected: (rows, repeats) => ({ c: rows, s: sum(rows), m: 32 * repeats }),
  },
  window: {
    sql: "SELECT count(*)::int c, max(r)::int m FROM (SELECT pad,row_number() OVER (PARTITION BY grp ORDER BY pad) r FROM t) q",
    expected: (rows) => ({ c: rows, m: Math.ceil(rows / 100) }),
  },
};

const reach = createReach("spill cost", SPILL_COST_REACH);
afterAll(() => reach.assertReached());

async function measure(
  name: keyof typeof SHAPES,
  rows: number,
  repeats: number,
  mib: number,
  settle: boolean,
) {
  const shape = SHAPES[name];
  const count = new ScratchCount();
  const db = await MinnowDatabase.open({
    backend: createOpfsBackend({
      directory: count.directory(new FastSimDisk()),
      name: "spill-cost",
      locks: new SimLocks(),
    }),
    memoryLimitBytes: mib << 20,
  });
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY, grp INT NOT NULL, pad TEXT NOT NULL)");
    await db.execute(
      `INSERT INTO t SELECT g,g%100,repeat(md5(g::text),${String(repeats)}) FROM generate_series(1,${String(rows)}) x(g)`,
    );
    // Right after a load the rows are in memory and move to disk while the query runs.
    if (settle) await new Promise((resolve) => setTimeout(resolve, 1000));
    count.clear();
    expect((await db.query(shape.sql)).rows()).toEqual([shape.expected(rows, repeats)]);
    return { operations: count.operations, written: count.written };
  } finally {
    await db.close();
  }
}

for (const name of Object.keys(SHAPES) as Array<keyof typeof SHAPES>)
  it.each(seedsFor("next-spill-cost", [0x51c0, 0x51c1]))(
    `${name} spills in blocks (seed %i)`,
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            // Wide rows: a page holds few of them, so per-row work shows. Narrow rows: a buffer
            // holds thousands of them, in more than one chunk. 9 to 13 MB in all.
            wide: fc.integer({ min: 40, max: 100 }),
            narrow: fc.integer({ min: 3, max: 6 }),
            megabytes: fc.integer({ min: 9, max: 13 }),
          }),
          async ({ wide, narrow, megabytes }) => {
            for (const repeats of [wide, narrow]) {
              reach.beginHistory();
              reach.reach(repeats === wide ? "wide rows" : "narrow rows");
              const width = 32 * repeats,
                rows = Math.floor((megabytes * 1_000_000) / width),
                bytes = rows * width;
              for (const settle of [false, true]) {
                const cost = await measure(name, rows, repeats, 32, settle);
                expect(cost.written, "the query spilled").toBeGreaterThan(bytes / 4);
                expect(cost.operations, "scratch operations").toBeLessThan(bytes / 4096);
                expect(cost.written / bytes, "times a byte was written").toBeLessThan(12);
                reach.reach(settle ? "settled load" : "right after the load");
              }
              reach.reach(name);
            }
          },
        ),
        {
          seed,
          numRuns: 2,
          endOnFailure: true,
          // Right after the load the writer still holds memory, and an aggregate starts small.
          examples: [[{ wide: 40, narrow: 6, megabytes: 9 }]],
        },
      );
    },
  );

it.each(seedsFor("next-spill-fits", [0x51f0, 0x51f1]))(
  "a query over a tenth of the cap writes nothing to scratch (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          mib: fc.integer({ min: 48, max: 96 }),
          repeats: fc.oneof(fc.integer({ min: 3, max: 6 }), fc.integer({ min: 24, max: 64 })),
          settle: fc.boolean(),
        }),
        async ({ mib, repeats, settle }) => {
          const rows = Math.floor((mib * (1 << 20)) / 10 / (32 * repeats));
          for (const name of Object.keys(SHAPES) as Array<keyof typeof SHAPES>) {
            const { written } = await measure(name, rows, repeats, mib, settle);
            expect(written, name).toBe(0);
          }
          reach.beginHistory();
          reach.reach("fits in memory");
        },
      ),
      { seed, numRuns: 3, endOnFailure: true },
    );
  },
);
