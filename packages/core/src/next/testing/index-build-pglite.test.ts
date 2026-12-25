/**
 * Indexes built from rows a table already has, against PostgreSQL (PGlite): CREATE INDEX, and the
 * index an ALTER TABLE rebuilds for a foreign key, on tables whose keys fit one piece of a build's memory, or many (write/index-build.ts).
 *
 * Law: PostgreSQL's rows and SQLSTATEs through every index, whatever the build had to write to
 * disk: before and after the runs reach a root, after writes in the build's own transaction, after
 * a rollback, and after power is lost and the store opens again, at the same memory cap or a
 * smaller one. An older reader keeps the rows of its snapshot.
 *
 * Generated: key columns (text, integers, two columns, descending), NULLs, repeated keys, unique
 * or not, narrow and wide keys, the bound of a piece (the cap's own, or a few kilobytes so small
 * tables make many pieces), and the statements around the build.
 *
 * Limits: wide keys run at 64 MB or more, and a range of them is read only through an index;
 * scans of wide text under small caps are wide-text-scan-pglite.test.ts's. A crash at every step
 * is write/crash-sweep-index-build.test.ts's; memory left behind, cancellation and storage
 * failures are write/index-build.test.ts's.
 */
import { afterAll, afterEach, beforeEach, expect, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, INDEX_BUILD_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { FastSimDisk } from "../storage/fast-sim-disk.test-support.js";
import { SimBackend } from "../storage/sim-disk.js";
import { WritePathImpl } from "../write/engine.js";
import { IndexBuild } from "../write/index-build.js";
import { ownPglite } from "./own-pglite.test-support.js";

// Builds are cut into some 900 pieces: the longest history takes about 45 s on a loaded machine.
vi.setConfig({ testTimeout: heavyTestTimeout(180_000) });

const MB = 1024 * 1024;
const reach = createReach("index builds", INDEX_BUILD_REACH);
afterAll(() => {
  reach.assertReached();
});

const { pg, it } = ownPglite();

/** What the builds of the last statement (or open) did. */
const took = { pieces: 0, largest: 0, passes: 0, published: 0 };
/** A piece's bound for every build, or null for the cap's own. */
let bound: number | null = null;

beforeEach(() => {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with their receiver
  const { add, repeatedKey, settle } = IndexBuild.prototype;
  vi.spyOn(IndexBuild.prototype, "add").mockImplementation(async function (
    this: IndexBuild,
    delta,
  ) {
    took.pieces++;
    await add.call(this, delta);
    for (const run of this.runs) took.largest = Math.max(took.largest, run.level);
  });
  vi.spyOn(IndexBuild.prototype, "repeatedKey").mockImplementation(async function (
    this: IndexBuild,
  ) {
    const key = await repeatedKey.call(this);
    if (key !== null) took.passes++;
    return key;
  });
  vi.spyOn(IndexBuild.prototype, "settle").mockImplementation(function (this: IndexBuild) {
    if (this.written) took.published++;
    settle.call(this);
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const own = Object.getOwnPropertyDescriptor(WritePathImpl.prototype, "indexBuildBytes")?.get;
  vi.spyOn(WritePathImpl.prototype, "indexBuildBytes", "get").mockImplementation(function (
    this: WritePathImpl,
  ) {
    return bound ?? (own?.call(this) as number);
  });
});
afterEach(() => {
  vi.restoreAllMocks();
  bound = null;
});

interface Runner {
  execute(sql: string): Promise<unknown>;
  query(sql: string): Promise<{ tuples(): unknown[][] }>;
}

const outcome = (work: Promise<unknown>): Promise<string | null> =>
  work.then(
    () => null,
    (error: unknown) => {
      const { sqlState, code } = error as { sqlState?: string; code?: string };
      return sqlState ?? code ?? String(error);
    },
  );

class Undone extends Error {}

/** The histories of a seed, each with a random stream of its own. */
const histories = (seed: number) => {
  const random = mulberry32(seed);
  return Array.from({ length: 9 }, () => Math.floor(random() * 0x1_0000_0000));
};

for (const seed of seedsFor("next-index-build", [0x1db0, 0x1db1, 0x1db2, 0x1db3]))
  for (const [history, start] of histories(seed).entries())
    it(`builds indexes as PostgreSQL does (seed ${String(seed)}, history ${String(history)})`, async () => {
      const random = mulberry32(start);
      const pick = (n: number): number => Math.floor(random() * n);
      const chance = (p: number): boolean => random() < p;
      reach.beginHistory();
      const part = (history + seed) % 9;
      // One history a seed fills pieces of the cap's own bound with wide keys, 20 MB of them (one
      // delta of so many is refused at 64 MB); the others take a
      // bound small enough that a few thousand narrow keys make several pieces, or many.
      const real = part === 0;
      bound = real ? null : (([8, 24, 64, 1024][pick(4)] ?? 8) * 1024) | 0;
      const rows = real ? 21_000 : 300 + pick(5_000);
      const wide = real || chance(0.15);
      const least = wide ? 64 : 32;
      const cap = Math.max(least, [32, 64, 256][pick(3)] ?? 64);
      const label = `seed ${String(seed)} history ${String(history)} (${String(cap)} MB, ${String(rows)} rows, bound ${String(bound)})`;
      const disk = new FastSimDisk({ seed: seed + history });
      const open = (on: FastSimDisk, mb: number) =>
        MinnowDatabase.open({ backend: new SimBackend(on), memoryLimitBytes: mb * MB });
      let db = await open(disk, real ? least : cap);
      const ran: string[] = [];
      const run = async (on: Runner, sql: string): Promise<string | null> => {
        ran.push(sql);
        const state = await outcome(on.execute(sql));
        expect(state, `${label}: ${sql}\nafter\n${ran.join("\n")}`).toBe(
          await outcome(pg.exec(sql)),
        );
        return state;
      };
      await pg.exec("ROLLBACK");
      await pg.exec("DROP TABLE IF EXISTS f, p, t CASCADE");
      await run(db, "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT, u INT, v INT)");
      // Few texts repeat within one piece, many only across pieces.
      const distinct = real ? rows / 2 + pick(rows) : 5 + pick(chance(0.3) ? 40 : rows);
      const spread = String(1 + pick(rows * 2));
      // (Wide keys stay under PostgreSQL's 2,704 bytes: longer ones it refuses, 54000.)
      const text = `md5(((g * 31) % ${String(distinct)})::text)${wide ? " || repeat('w', 900 + g % 90)" : ""}`;
      const load = (from: number, to: number) =>
        `INSERT INTO t SELECT g, CASE WHEN g % 17 = 0 THEN NULL ELSE (g * 7919) % ${spread} END, CASE WHEN g % 13 = 0 THEN NULL ELSE ${text} END, g * 3, g % 100 FROM generate_series(${String(from)}, ${String(to)}) s(g)`;
      for (let at = 1; at <= rows; at += 2_000) await run(db, load(at, Math.min(rows, at + 1_999)));
      if (chance(0.5))
        await run(db, `DELETE FROM t WHERE id % ${String(real ? 12 : 3 + pick(9))} = 0`);
      if (chance(0.5))
        await run(db, `UPDATE t SET a = a + 1 WHERE v < ${String(10 + pick(60))} AND id % 2 = 1`);
      let next = rows + 1;

      const same = async (sql: string, on: Runner, why: string): Promise<void> => {
        const result = await on.query(sql).catch((error: unknown) => {
          throw new Error(`${label}: ${why}: ${sql}\nafter\n${ran.join("\n")}`, { cause: error });
        });
        const native = result.tuples().map((row) => JSON.stringify(row));
        const { rows: found } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
        const wanted = found.map((row) => JSON.stringify(row));
        const at = wanted.findIndex((row, k) => row !== native[k]);
        // The first row that differs, not a listing of thousands.
        expect(
          at >= 0 || native.length !== wanted.length
            ? { rows: native.length, at, row: native[at] }
            : null,
          `${label}: ${why}: ${sql}\n${String(wanted.length)} rows, ${wanted[at] ?? ""}\nafter\n${ran.join("\n")}`,
        ).toBeNull();
      };
      /** Reads the table, then each key column by equality, by range, in order and by NULL. */
      const compare = async (on: Runner, why: string): Promise<void> => {
        const key = `(SELECT b FROM t WHERE id = ${String(1 + pick(next))})`;
        const at = String(pick(Number(spread)));
        const range = "SELECT id FROM t WHERE b >= '7' AND b < '7a' ORDER BY id";
        const led = await pg.query(
          "SELECT 1 FROM pg_indexes WHERE tablename = 't' AND indexdef LIKE '%(b%'",
        );
        if (!wide || (led.rows.length > 0 && distinct > 1_000)) await same(range, on, why);
        for (const sql of [
          "SELECT id, a, u, v FROM t ORDER BY id",
          `SELECT id FROM t WHERE b = ${key} ORDER BY id`,
          "SELECT b, id FROM t WHERE b IS NOT NULL ORDER BY b, id LIMIT 20",
          `SELECT id FROM t WHERE a = ${at} ORDER BY id`,
          `SELECT id FROM t WHERE a BETWEEN ${at} AND ${at} + 40 ORDER BY id`,
          "SELECT a, b, id FROM t ORDER BY a DESC NULLS LAST, b NULLS FIRST, id LIMIT 20",
          "SELECT count(*)::int, count(a)::int FROM t WHERE a IS NULL OR b IS NULL",
          `SELECT id FROM t WHERE u = ${String(3 * (1 + pick(next)))}`,
          `SELECT id FROM t WHERE a = ${at} AND b > '5' ORDER BY b, id`,
        ])
          await same(sql, on, why);
      };
      const writes = async (on: Runner): Promise<void> => {
        const low = pick(80);
        // (At 64 MB a transaction that made an index keeps some 4,000 changed wide rows, no more.)
        const last = String(low + (real ? 4 : 9));
        for (const sql of [
          `UPDATE t SET b = b || 'n', a = a - 3 WHERE v BETWEEN ${String(low)} AND ${last}`,
          `DELETE FROM t WHERE v = ${String(pick(100))}`,
          load(next, next + 40),
          // A key deleted and written again: its tombstone and new entry are newer than the build.
          `UPDATE t SET b = NULL WHERE v = ${String(low)}`,
        ])
          await run(on, sql);
        next += 41;
      };
      let named = 0;
      const define = (columns: string, unique = false) =>
        `CREATE ${unique ? "UNIQUE " : ""}INDEX t_i${String(++named)} ON t (${columns})`;
      /** Runs a build on both, and notes how it was made. */
      const build = async (on: Runner, sql: string): Promise<string | null> => {
        Object.assign(took, { pieces: 0, largest: 0, passes: 0, published: 0 });
        const state = await run(on, sql);
        if (state === null) {
          if (took.pieces === 0) reach.reach("built in memory");
          else reach.reach("built as sorted pieces");
          if (took.pieces > 1 && bound === null) reach.reach("pieces of the cap's own bound");
          if (took.largest > 1) reach.reach("pieces merged");
        } else {
          expect(state).toBe("23505");
          if (took.passes > 0) reach.reach("duplicate across pieces");
          else if (bound !== null && bound < 64 * 1024) reach.reach("duplicate within a piece");
        }
        return state;
      };
      const plain = ["b", "a", "a, b", "b, a", "a DESC, b"];
      const some = () => plain[pick(plain.length)] ?? "b";

      await compare(db, "loaded");
      const older =
        part === 1
          ? await db.query("SELECT count(*)::int, max(b) FROM t").then((r) => r.tuples())
          : null;
      if (part === 1) {
        await db.transaction(
          async (reader) => {
            const read = "SELECT count(*)::int, max(b) FROM t";
            expect((await reader.query(read)).tuples()).toEqual(older);
            await build(db, define("b"));
            await writes(db);
            if (took.pieces > 0) reach.reach("older reader beside the build");
            await compare(db, "beside an older reader");
            expect((await reader.query(read)).tuples(), `${label}: older reader`).toEqual(older);
          },
          { readOnly: true },
        );
      }
      // Duplicates of `b`, and of `a` once it wraps: refused as PostgreSQL refuses them.
      const refused = await build(db, define(chance(0.5) ? "b" : "a, b", true));
      if (refused !== null) await compare(db, "after a refused unique build");
      if ((await build(db, define("u", true))) === null && took.pieces > 0)
        reach.reach("unique build of distinct keys");
      // (Refused exactly when row 14 is still there: the index just built is asked.)
      await run(db, `INSERT INTO t VALUES (${String(next++)}, 1, 'dup', 3 * 14, 1)`);
      if (part === 2) {
        // The primary key serves the foreign key until its column `w` goes: its support is rebuilt.
        for (const sql of [
          "DROP TABLE IF EXISTS f",
          "DROP TABLE IF EXISTS p",
          "CREATE TABLE p (k TEXT PRIMARY KEY)",
          "INSERT INTO p SELECT DISTINCT b FROM t WHERE b IS NOT NULL",
          "CREATE TABLE f (k TEXT REFERENCES p (k), w INT, v INT, PRIMARY KEY (k, w))",
          "INSERT INTO f SELECT b, id, v FROM t WHERE b IS NOT NULL",
        ])
          await run(db, sql);
        await build(db, "ALTER TABLE f DROP COLUMN w");
        if (took.pieces > 0) reach.reach("foreign key's support index rebuilt");
        await run(db, "INSERT INTO p VALUES ('free')");
        await run(db, "DELETE FROM p WHERE k = 'free'");
        await run(db, "DELETE FROM p WHERE k = (SELECT min(k) FROM f)");
        await run(db, "DELETE FROM f WHERE k = (SELECT min(k) FROM f)");
        await run(db, "DELETE FROM p WHERE k < (SELECT min(k) FROM f)");
        await same("SELECT k, v FROM f ORDER BY k, v", db, "after the support's rebuild");
      }

      for (let round = 0; round < 2; round++) {
        const why = `round ${String(round)}`;
        if (chance(0.7)) {
          const back = chance(0.35);
          await pg.exec("BEGIN");
          ran.push(`BEGIN, to ${back ? "roll back" : "commit"}`);
          let spilled = 0;
          const table = { gone: false };
          await db
            .transaction(async (tx) => {
              const on = tx as unknown as Runner;
              const early = chance(0.5);
              if (early) await writes(on);
              if (chance(0.5)) {
                await run(on, "SAVEPOINT s");
                await build(on, define(some()));
                if (took.pieces > 0) reach.reach("build undone with its savepoint");
                if (chance(0.5)) await writes(on);
                await compare(on, `${why} before its savepoint's rollback`);
                await run(on, "ROLLBACK TO SAVEPOINT s");
                await compare(on, `${why} after its savepoint's rollback`);
              }
              await build(on, define(some()));
              const first = took.pieces;
              spilled += first;
              if (first > 0 && early)
                reach.reach("rows written before the build in its transaction");
              if (chance(0.5)) {
                await writes(on);
                if (first > 0) reach.reach("rows written after the build in its transaction");
              }
              if (chance(0.4)) {
                await build(on, define(some()));
                if (first > 0 && took.pieces > 0) reach.reach("two builds in one transaction");
                spilled += took.pieces;
              }
              await compare(on, `${why} in its transaction`);
              const end = pick(6);
              if (end === 0) {
                await run(on, `DROP INDEX t_i${String(named)}`);
                if (spilled > 0) reach.reach("built index dropped in its transaction");
              } else if (end === 1 && round === 1) {
                await run(on, "TRUNCATE t");
                await run(on, load(1, 50));
                if (spilled > 0) reach.reach("built table truncated in its transaction");
              } else if (end === 2 && round === 1) {
                await run(on, "DROP TABLE t");
                if (spilled > 0) reach.reach("built table dropped in its transaction");
                table.gone = !back;
              }
              if (end !== 2 || round !== 1) await compare(on, `${why} at its transaction's end`);
              if (back) throw new Undone();
            })
            .catch((error: unknown) => {
              if (!(error instanceof Undone)) throw error;
              if (spilled > 0) reach.reach("build undone with its transaction");
            });
          await pg.exec(back ? "ROLLBACK" : "COMMIT");
          if (table.gone) break;
        } else {
          await build(db, define(some()));
          if (took.pieces > 0 && took.published === 0)
            reach.reach("written before the build's flush");
          await writes(db);
        }
        // Power is lost here: the catalog change is in the log, the runs perhaps in no root yet.
        const image = FastSimDisk.crashedFrom(disk.snapshotPreCrash(), 0x86);
        const pending = took.pieces > 0 && took.published === 0;
        await compare(db, why);
        const smaller = chance(0.5) ? least : cap;
        Object.assign(took, { pieces: 0, largest: 0, passes: 0, published: 0 });
        const again = await open(image, smaller);
        if (pending) reach.reach("power lost before the build's flush");
        if (took.pieces > 0) reach.reach("rebuilt as sorted pieces at open");
        if (smaller < cap) reach.reach("reopened under a smaller cap");
        await compare(again, `${why}, opened after a power loss`);
        expect((await again.checkIntegrity()).ok, `${label}: ${why}, after a power loss`).toBe(
          true,
        );
        await again.close();
      }
      if ((await pg.query("SELECT 1 FROM pg_tables WHERE tablename = 't'")).rows.length > 0) {
        expect((await db.checkIntegrity()).ok, label).toBe(true);
        await db.compact();
        await compare(db, "compacted");
        // Rebuilds each index as CREATE INDEX builds it.
        await db.reindex("t");
        await compare(db, "reindexed");
        await db.close();
        db = await open(disk, least);
        await compare(db, "reopened");
        await writes(db);
        await compare(db, "written after a reopen");
        expect((await db.checkIntegrity()).ok, label).toBe(true);
      }
      await db.close();
    });
