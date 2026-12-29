/**
 * Index reads whose keys come from subqueries, with values from a few bytes to far wider than an
 * index holds, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's rows, whatever the width of the subquery's value and whether it was known when
 * the plan reserved its memory. A value that was known (the statement started over and computed it
 * first, exec/run.ts `computeFirst`) is in the reservation: the read asks for nothing more. One
 * that was not is read with memory taken as growth (exec/required-step.ts), given back when the
 * index read ends. A statement is refused (53200) only where the cap has no room for its values.
 *
 * Generated: the value's width and bytes per character, the shape of the read (one key, a key
 * prefix, several keys, ranges, an array, an expression, an ordered page, an UPDATE and a DELETE),
 * plain, descending, composite and unique indexes, rows in memory or in stored runs, the cap,
 * whether the first run of each subquery is refused memory, and whether the keys find none free
 * when they first need more than was reserved.
 *
 * Limits: one connection, in-memory storage, text keys. The refusals are injected. An array of values
 * wider than index keys is left out: a scan compares those (exec/kernels/array.ts).
 */
import { afterAll, afterEach, beforeEach, expect, vi } from "vitest";
import { createReach, INDEX_KEY_SUBQUERY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ReservedGrant } from "../exec/admission.js";
import { QueryRuntime } from "../exec/run.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { ownPglite } from "./own-pglite.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const MB = 1024 * 1024;
const ROWS = 240;
const reach = createReach("index keys from subqueries", INDEX_KEY_SUBQUERY_REACH);
afterAll(() => {
  reach.assertReached();
});
const { pg, it } = ownPglite();

/** What is refused while a statement runs, and what it did. */
interface Seen {
  /** Each subquery's first run is refused, so the plan that ends the statement knows them all. */
  refuse: boolean;
  readonly refused: Set<number>;
  /** The keys find no free memory the first time they need more than was reserved. */
  deny: boolean;
  denied: boolean;
  /** The subqueries computed before the last plan. */
  first: number;
  /** How often its index reads asked for growth, and what was left of it when they closed. */
  grew: number;
  kept: number;
}
const nothing = (): Seen => ({
  refuse: false,
  refused: new Set(),
  deny: false,
  denied: false,
  first: 0,
  grew: 0,
  kept: 0,
});
let seen = nothing();
/** The grants of index reads. */
const KEYS = /\/(?:keyLookup|indexRange)#\d+/;
const grown = new Set<ReservedGrant>();

beforeEach(() => {
  /* eslint-disable @typescript-eslint/unbound-method -- forwarded with their receiver */
  const { registerPendingInitPlan, computeFirst, reclaimForRequiredStep } = QueryRuntime.prototype;
  const { allocate, close } = ReservedGrant.prototype;
  /* eslint-enable @typescript-eslint/unbound-method */
  vi.spyOn(QueryRuntime.prototype, "registerPendingInitPlan").mockImplementation(function (
    this: QueryRuntime,
    slot,
    runner,
    rel,
  ) {
    const run = (): Promise<void> => {
      if (!seen.refuse || seen.refused.has(slot)) return runner();
      seen.refused.add(slot);
      return Promise.reject(new MemoryAdmissionError("injected", 1e9, 5));
    };
    registerPendingInitPlan.call(this, slot, run, rel);
  });
  vi.spyOn(QueryRuntime.prototype, "computeFirst").mockImplementation(function (
    this: QueryRuntime,
    slots,
    next,
  ) {
    const first = [...slots];
    if (first.length > 0) {
      seen.first = first.length;
      // What an attempt took that did not end the statement does not count.
      seen.grew = 0;
    }
    computeFirst.call(this, first, next);
  });
  vi.spyOn(QueryRuntime.prototype, "reclaimForRequiredStep").mockImplementation(function (
    this: QueryRuntime,
    grant,
    bytes,
    signal,
  ) {
    if (KEYS.test(grant.label)) {
      seen.grew++;
      if (grant instanceof ReservedGrant) grown.add(grant);
    }
    return reclaimForRequiredStep.call(this, grant, bytes, signal);
  });
  vi.spyOn(ReservedGrant.prototype, "allocate").mockImplementation(function (
    this: ReservedGrant,
    bytes,
  ) {
    if (seen.deny && KEYS.test(this.label) && bytes > this.held - this.allocated) {
      seen.deny = false;
      seen.denied = true;
      return false;
    }
    return allocate.call(this, bytes);
  });
  vi.spyOn(ReservedGrant.prototype, "close").mockImplementation(function (this: ReservedGrant) {
    if (grown.delete(this)) seen.kept += this.extra.held;
    close.call(this);
  });
});
afterEach(() => {
  vi.restoreAllMocks();
  grown.clear();
});

const one = (id: number) => `(SELECT w FROM s WHERE id = ${String(id)})`;
/** Reads of `t` by keys that subqueries give; the last two change it. */
const shapes = [
  ["one key", `SELECT id, a FROM t WHERE b = ${one(1)} ORDER BY id`],
  ["one key", `SELECT id, a FROM t WHERE k = ${one(1)} ORDER BY id`],
  ["key prefix", `SELECT id, b FROM t WHERE b = ${one(1)} AND a = 2 ORDER BY id`],
  ["several keys", `SELECT id, a FROM t WHERE k IN (${one(1)}, ${one(2)}, ${one(3)}) ORDER BY id`],
  ["range", `SELECT id FROM t WHERE k >= ${one(1)} AND k < ${one(2)} ORDER BY id`],
  ["range", `SELECT count(*)::int FROM t WHERE b > ${one(1)} AND b <= ${one(2)}`],
  ["array", "SELECT id FROM t WHERE k = ANY(ARRAY(SELECT w FROM s)) ORDER BY id"],
  ["expression", `SELECT id FROM t WHERE k = ${one(1)} || '' ORDER BY id`],
  ["ordered page", `SELECT id FROM t WHERE k > ${one(1)} ORDER BY k LIMIT 5`],
  [
    "two reads",
    `SELECT id FROM (SELECT id FROM t WHERE k = ${one(1)} UNION ALL SELECT a FROM t WHERE k = ${one(2)}) q ORDER BY id`,
  ],
  ["write", `UPDATE t SET a = a + 1 WHERE k = ${one(1)}`],
  ["write", `DELETE FROM t WHERE k >= ${one(2)} AND k <= ${one(2)}`],
] as const;

for (const seed of seedsFor("next-index-key-subquery", [0x1e01, 0x1e02, 0x1e03, 0x1e04]))
  it(`reads by subqueries' keys as PostgreSQL does (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    for (let history = 0; history < 8; history++) {
      reach.beginHistory();
      // Under what a reservation assumes, over it, over what its slack holds, over any index key.
      const size = history % 4;
      const letter = history !== 7 && random() < 0.5 ? "w" : "€";
      const width =
        [
          2 + pick(400),
          540 + pick(2_000),
          6_000 + pick(4_000),
          (history === 7 ? 800_000 : 200_000) + pick(200_000),
        ][size] ?? 0;
      const cap = history === 7 ? 256 : ([32, 64, 256][pick(3)] ?? 64);
      // Of the keys that an index can hold, some are the subqueries' values.
      const keyed = Math.min(width, 10_000);
      const stored = random() < 0.5;
      const label = `seed ${String(seed)} history ${String(history)} (${String(cap)} MB, ${String(width)} of ${letter}, ${stored ? "stored" : "in memory"})`;
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: cap * MB,
      });
      const both = async (sql: string): Promise<void> => {
        await db.execute(sql);
        await pg.exec(sql);
      };
      try {
        await pg.exec("DROP TABLE IF EXISTS s, t");
        await both("CREATE TABLE s (id INT PRIMARY KEY, w TEXT)");
        await both("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT, k TEXT)");
        const text = (value: string, chars: number) =>
          `lpad((${value})::text, ${String(chars)}, '${letter}')`;
        const groups = 20 + pick(60);
        for (let from = 1; from <= ROWS; from += 60)
          await both(
            `INSERT INTO t SELECT g, g % 7, ${text(`g % ${String(groups)}`, keyed)}, ${text("g", keyed)} FROM generate_series(${String(from)}, ${String(from + 59)}) s(g)`,
          );
        const low = 1 + pick(ROWS / 2);
        for (const [at, value] of [low, low + 1 + pick(60), 1 + pick(ROWS)].entries())
          await both(`INSERT INTO s VALUES (${String(at + 1)}, ${text(String(value), width)})`);
        // PostgreSQL needs no indexes for its rows, and could not hold these keys.
        await db.execute(`CREATE INDEX t_b ON t (b${random() < 0.5 ? "" : " DESC"})`);
        await db.execute("CREATE INDEX t_ba ON t (b, a)");
        await db.execute("CREATE UNIQUE INDEX t_k ON t (k)");
        if (stored) await db.compact();
        for (const [shape, sql] of shapes) {
          if (shape === "array" && size === 3) continue;
          for (const refuse of shape === "write" ? [false] : [false, true]) {
            const why = `${label}${refuse ? ", refused first" : ""}: ${sql}`;
            seen = { ...nothing(), refuse, deny: !refuse && random() < 0.5 };
            let rows: string | null;
            try {
              rows =
                shape === "write"
                  ? await db.execute(sql).then(() => "")
                  : JSON.stringify((await db.query(sql)).tuples());
            } catch (error) {
              // Values that an index cannot hold may take more than a small cap has.
              if (size < 3 || cap > 64 || !(error instanceof MemoryAdmissionError))
                throw new Error(why, { cause: error });
              rows = null;
            }
            if (rows === null) {
              reach.reach("no room for the values");
              // (A write that was refused changed nothing.)
              continue;
            }
            const { rows: found } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
            if (shape !== "write") expect(rows, why).toBe(JSON.stringify(found));
            expect(seen.kept, `${why}: growth kept after the index read`).toBe(0);
            if (seen.first > 0) {
              expect(seen.grew, `${why}: growth for a value known before`).toBe(0);
              if (size > 0) reach.reach("wide value known before the reservation");
            }
            if (seen.grew > 0) reach.reach("room for a wide key taken as growth");
            if (seen.denied) reach.reach("a key larger than its workspace, with no memory free");
          }
        }
        const all = "SELECT id, a FROM t ORDER BY id";
        expect(JSON.stringify((await db.query(all)).tuples()), label).toBe(
          JSON.stringify((await pg.query<unknown[]>(all, [], { rowMode: "array" })).rows),
        );
      } finally {
        await db.close();
      }
    }
  });
