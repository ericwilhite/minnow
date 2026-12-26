/**
 * Statements that run while memory is short, against PostgreSQL.
 *
 * Law: docs/engine/memory: a statement short of memory completes with the rows it always has, or is
 * refused with SQLSTATE 53200. PostgreSQL (PGlite) owns the rows. `UPDATE ... FROM` with several
 * matching source rows is ours to define (changelog, "`UPDATE ... FROM` with several matches"): the
 * first source row read, with or without enough memory.
 *
 * Growth is refused with a patched `Governor.grow`, so an operator has its admitted minimum and one
 * progress loan, as beside statements that hold everything else.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { createReach, MEMORY_PRESSURE_SQL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { HashJoin } from "../exec/join.js";
import { JoinTable } from "../exec/join-table.js";
import { SpillFiles } from "../exec/spill-pages.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: 120_000, hookTimeout: 60_000 });

const reach = createReach("statements under memory pressure", MEMORY_PRESSURE_SQL_REACH);
let pg: PGlite;
let backend: MemoryBackend;
/** Bytes written to spill files since the last statement. */
let spilled = 0;
/** The joins run since the last statement. */
let joins: HashJoin[] = [];

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
});
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
beforeEach(async () => {
  backend = new MemoryBackend();
  await pg.exec("DROP TABLE IF EXISTS a; DROP TABLE IF EXISTS b");
  // eslint-disable-next-line @typescript-eslint/unbound-method -- the wrapper preserves the receiver
  const append = SpillFiles.prototype.append;
  vi.spyOn(SpillFiles.prototype, "append").mockImplementation(function (
    this: SpillFiles,
    run,
    page,
    rows,
  ) {
    spilled += page.length;
    return append.call(this, run, page, rows);
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- the wrapper preserves the receiver
  const probe = HashJoin.prototype.probe;
  vi.spyOn(HashJoin.prototype, "probe").mockImplementation(function (this: HashJoin, sink) {
    joins.push(this);
    return probe.call(this, sink);
  });
});
afterEach(() => {
  vi.restoreAllMocks();
});

/** Runs the statements in Minnow and PostgreSQL, in a database with room for them. */
async function load(statements: readonly string[]): Promise<void> {
  const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 256 << 20 });
  try {
    for (const sql of statements) {
      await pg.exec(sql);
      await db.execute(sql);
    }
    await db.compact();
  } finally {
    await db.close();
  }
}

/**
 * Refuses growth of the grants whose label matches, after the first `granted` requests. Returns how
 * to allow it again.
 */
function refuseGrowth(labels: RegExp, granted = 0): () => void {
  let left = granted;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- the wrapper preserves the receiver
  const grow = Governor.prototype.grow;
  const spy = vi.spyOn(Governor.prototype, "grow").mockImplementation(function (
    this: Governor,
    grant,
    bytes,
  ) {
    if (grant.spillable && labels.test(grant.label) && left-- <= 0) return false;
    return grow.call(this, grant, bytes);
  });
  return () => spy.mockRestore();
}

const series = (from: number, to: number) => `generate_series(${String(from)}, ${String(to)}) s(g)`;

// Three or more of these at once left no room to grow. The join then split and rebuilt the same
// partitions without end, and the others waited behind it for memory.
it.each(seedsFor("next-pressure-concurrent-joins", [0x6a01, 0x6a02]))(
  "finishes several joins that feed a sort at 32 MiB (seed %i)",
  async (seed) => {
    await load([
      "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)",
      ...[1, 1001, 2001].map(
        (from) =>
          `INSERT INTO a SELECT g, g % 97, repeat(md5(g::text), 12) FROM ${series(from, from + 999)}`,
      ),
    ]);
    const sql = "SELECT a.id, b.pad FROM a JOIN a b ON a.id = b.id ORDER BY b.pad";
    const want = (await pg.query(sql)).rows;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- the wrapper preserves the receiver
    const buildJob = JoinTable.buildJob;
    let tables = 0;
    let most = Infinity;
    vi.spyOn(JoinTable, "buildJob").mockImplementation((...args) => {
      if (++tables > most) throw new Error(`No progress: ${String(tables)} hash tables were built`);
      return buildJob.apply(JoinTable, args);
    });
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 3, max: 8 }), async (count) => {
        reach.beginHistory();
        tables = 0;
        spilled = 0;
        // Each join has at most one level of 16 partitions here, one table each.
        most = count * 64;
        const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 32 << 20 });
        const waits: number[] = [];
        try {
          const running = Array.from({ length: count }, () => db.query(sql));
          const watch = setInterval(() => {
            void db.memoryStats().then(
              (stats) => waits.push(stats.waitingRequests),
              () => undefined,
            );
          }, 2);
          try {
            for (const result of await Promise.all(running)) expect(result.rows()).toEqual(want);
          } finally {
            clearInterval(watch);
          }
          const stats = await db.memoryStats();
          expect(stats.waitingRequests).toBe(0);
          expect(stats.loanedBytes).toBe(0);
        } finally {
          await db.close();
        }
        if (spilled > 0) reach.reach("concurrent joins spilled");
        if (waits.some((n) => n > 0)) reach.reach("a join waited for admission");
      }),
      { seed, numRuns: 3, examples: [[5]], endOnFailure: true },
    );
  },
);

/** A column of the wide joins: its type, and its value for row `g`. Doubles hold whole numbers. */
const COLUMNS = [
  {
    type: "NUMERIC(30, 4)",
    value: (c: string) => `g * ${c} * 10000000000000000000::numeric + 0.25`,
  },
  {
    type: "NUMERIC(30, 4)",
    value: (c: string) => `g * ${c} * 10000000000000000000::numeric + 0.25`,
  },
  {
    type: "NUMERIC(30, 4)",
    value: (c: string) => `g * ${c} * 10000000000000000000::numeric + 0.25`,
  },
  { type: "NUMERIC(10, 2)", value: (c: string) => `(g * ${c}) % 90000 + 0.5` },
  { type: "DOUBLE PRECISION", value: (c: string) => `(g * ${c}) % 100003` },
  { type: "INTEGER", value: (c: string) => `(g * ${c}) % 100003` },
  { type: "BIGINT", value: (c: string) => `(g * ${c})::bigint * 100000` },
] as const;

it.each(seedsFor("next-pressure-wide-joins", [0x3d01, 0x3d02, 0x3d03]))(
  "joins many NUMERIC columns with no memory but the minimum, not a row at a time (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const pick = <T>(items: readonly T[]): T => {
      const item = items[Math.floor(random() * items.length)];
      if (item === undefined) throw new Error("Nothing to pick from");
      return item;
    };
    for (const kind of ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]) {
      reach.beginHistory();
      const rows = 1500 + Math.floor(random() * 1500);
      // 12 columns of 128 bits are where a chunk of 2,048 rows no longer widens within 1 MiB.
      const width = pick([4, 12, 20, 28]);
      const columns = Array.from({ length: width }, (_, i) => ({
        name: `c${String(i)}`,
        ...pick(COLUMNS),
      }));
      const table = (name: string, factor: number) => [
        `DROP TABLE IF EXISTS ${name}`,
        `CREATE TABLE ${name} (id INTEGER PRIMARY KEY, k INTEGER, ${columns.map((c) => `${c.name} ${c.type}`).join(", ")})`,
        ...[1, 1001, 2001]
          .filter((from) => from <= rows)
          .map(
            (from) =>
              `INSERT INTO ${name} SELECT g, (g * ${String(factor)}) % ${String(rows + 3)}, ${columns.map((c, i) => c.value(String(i + 1))).join(", ")} FROM ${series(from, Math.min(rows, from + 999))}`,
          ),
      ];
      await load([...table("a", 31), ...table("b", 17)]);
      // The other side's id beside each value: a value of another row changes the sum.
      const sum = (side: string, other: string, c: string) =>
        `sum(${side}.${c} * (coalesce(${other}.id, 5) % 1009))::numeric::text`;
      const sql = `SELECT count(*)::text n, ${columns
        .flatMap((c) => [
          `${sum("a", "b", c.name)} a_${c.name}`,
          `${sum("b", "a", c.name)} b_${c.name}`,
        ])
        .join(", ")} FROM a ${kind} b ON a.k = b.k`;
      const want = (await pg.query(sql)).rows;
      for (const refused of [true, false]) {
        const allow = refused ? refuseGrowth(/join/u) : () => undefined;
        joins = [];
        const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 64 << 20 });
        try {
          expect((await db.query(sql)).rows(), `${kind}, ${String(width)} columns`).toEqual(want);
          expect((await db.memoryStats()).loanedBytes).toBe(0);
        } finally {
          allow();
          await db.close();
        }
        const profile = joins[0]?.profile;
        if (profile === undefined) throw new Error("No hash join ran");
        // The keys are all different, so every partition splits: none is joined in tiny chunks.
        expect(
          profile.chunkPasses,
          `${kind}, ${String(width)} columns: chunks`,
        ).toBeLessThanOrEqual(64);
        expect(profile.loans, `${kind}, ${String(width)} columns: loans`).toBeLessThanOrEqual(128);
        if (profile.spilledBytes === 0) {
          if (!refused) reach.reach("wide join in memory");
          continue;
        }
        reach.reach("wide join spilled");
        const wide = columns.filter((c) => c.type === "NUMERIC(30, 4)").length;
        if (wide >= 12) reach.reach("12 or more 128-bit columns spilled");
        if (wide > 0 && wide < width) reach.reach("128-bit columns beside other types spilled");
      }
    }
  },
);

// A join builds on the side with fewer rows, and may swap the sides of a spilled partition when the
// other has fewer bytes. So: many narrow source rows, and few wide ones.
it.each(seedsFor("next-pressure-update-from", [0x5f01, 0x5f02, 0x5f03]))(
  "UPDATE ... FROM uses the first source row it reads, spilled or not (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    for (const wide of [false, true]) {
      reach.beginHistory();
      const targets = 1000 + Math.floor(random() * 1000);
      const sources = wide
        ? Math.floor(targets * (0.6 + random() * 0.3))
        : targets * (8 + Math.floor(random() * 6));
      // Every source key has several rows; of the targets, all or some have one.
      const keys = wide ? Math.floor(sources / 5) : targets;
      const factor = [7, 11, 13, 17][Math.floor(random() * 4)] ?? 7;
      const chunks: string[] = [];
      for (let from = 1; from <= sources; from += 4000)
        chunks.push(
          `INSERT INTO b SELECT g, (g * ${String(factor)}) % ${String(keys)} + 1, g, repeat(md5(g::text), ${wide ? "60" : "8"}) FROM ${series(from, Math.min(sources, from + 3999))}`,
        );
      await load([
        "DROP TABLE IF EXISTS a",
        "DROP TABLE IF EXISTS b",
        "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, n INTEGER)",
        "CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, pad TEXT)",
        `INSERT INTO a SELECT g, g % ${String(keys + 1)}, 0, 0 FROM ${series(1, targets)}`,
        ...chunks,
      ]);
      // The source is read in primary key order, so the first one read has the smallest id.
      const want = (
        await pg.query(
          "SELECT a.id, coalesce(s.v, 0) v, coalesce(length(s.pad), 0) n FROM a LEFT JOIN (SELECT DISTINCT ON (k) * FROM b ORDER BY k, id) s ON a.k = s.k ORDER BY a.id",
        )
      ).rows;
      for (const refused of [false, true]) {
        const allow = refused ? refuseGrowth(/join/u) : () => undefined;
        joins = [];
        const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 48 << 20 });
        try {
          await db.execute("UPDATE a SET v = 0, n = 0");
          await db.execute("UPDATE a SET v = b.v, n = length(b.pad) FROM b WHERE a.k = b.k");
          allow();
          expect(
            (await db.query("SELECT id, v, n FROM a ORDER BY id")).rows(),
            `${wide ? "wide" : "many"} sources, ${refused ? "spilled" : "with room"}`,
          ).toEqual(want);
        } finally {
          allow();
          await db.close();
        }
        const join = joins.find((j) => j.spec.oldestFirst === true);
        if (join === undefined) throw new Error("No join picked the source rows");
        if (!refused || join.profile.spilledBytes === 0) continue;
        reach.reach(
          join.spec.buildTypes.some((type) => type.kind === "text")
            ? "UPDATE ... FROM spilled its sources as the build side"
            : "UPDATE ... FROM spilled its sources as the probe side",
        );
      }
    }
  },
);

it.each(seedsFor("next-pressure-scalar-distinct", [0x1a01, 0x1a02]))(
  "counts distinct texts without GROUP BY when the aggregate cannot grow (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const distinct = 6000 + Math.floor(random() * 6000);
    const width = 200 + Math.floor(random() * 200);
    await load([
      "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)",
      ...[1, 6001, 12001].map(
        (from) =>
          `INSERT INTO a SELECT g, CASE WHEN g % 53 = 0 THEN NULL ELSE 'mail-' || g % ${String(distinct)} || '-' || repeat('x', ${String(width)}) END FROM ${series(from, from + 5999)}`,
      ),
    ]);
    // Other statements hold the memory from the start, or take it after the first growth.
    for (const [sql, granted] of [
      ["SELECT count(DISTINCT v)::int n FROM a", 0],
      ["SELECT count(DISTINCT v)::int n FROM a", 1],
      ["SELECT count(DISTINCT v)::int n, count(*)::int c, max(v) m FROM a", 0],
    ] as const) {
      reach.beginHistory();
      const want = (await pg.query(sql)).rows;
      const allow = refuseGrowth(/aggregate/u, granted);
      spilled = 0;
      const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 24 << 20 });
      try {
        expect((await db.query(sql)).rows(), sql).toEqual(want);
      } finally {
        allow();
        await db.close();
      }
      if (spilled > 0) reach.reach("DISTINCT without GROUP BY spilled");
    }
  },
);

it.each(seedsFor("next-pressure-ranks", [0x7e01, 0x7e02]))(
  "ranks and ties of a spilled sort without partitions keep PostgreSQL's rows (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const keys = 300 + Math.floor(random() * 600);
    await load([
      "CREATE TABLE a (id INTEGER PRIMARY KEY, k TEXT, v INTEGER)",
      ...[1, 3001, 6001].map(
        (from) =>
          // The first 40 bytes of every key are the same: the prefix kept in a spilled run never
          // decides, and one key's rows are many.
          `INSERT INTO a SELECT g, CASE WHEN g % 61 = 0 THEN NULL ELSE repeat('p', 40) || lpad(((g * 7919) % ${String(keys)})::text, 6, '0') || repeat('q', 300) END, g % 9 FROM ${series(from, from + 2999)}`,
      ),
    ]);
    const cut = 200 + Math.floor(random() * 1500);
    const queries = {
      row_number: `SELECT id, rn::int FROM (SELECT id, row_number() OVER (ORDER BY k, id) rn FROM a) q WHERE rn <= ${String(cut)} ORDER BY rn`,
      rank: `SELECT id, rn::int FROM (SELECT id, rank() OVER (ORDER BY k) rn FROM a) q WHERE rn <= ${String(cut)} ORDER BY rn, id`,
      "WITH TIES": `SELECT id FROM (SELECT id, k FROM a ORDER BY k FETCH FIRST ${String(cut)} ROWS WITH TIES) q ORDER BY id`,
    };
    for (const [name, sql] of Object.entries(queries)) {
      reach.beginHistory();
      const want = (await pg.query(sql)).rows;
      const allow = refuseGrowth(/sort|rank|window/iu);
      spilled = 0;
      const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 24 << 20 });
      try {
        expect((await db.query(sql)).rows(), name).toEqual(want);
      } finally {
        allow();
        await db.close();
      }
      if (spilled > 0) reach.reach(`${name as keyof typeof queries} spilled`);
    }
  },
);
