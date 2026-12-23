/**
 * A statement that calls `nextval` while it holds nearly all the memory, against PostgreSQL.
 *
 * A sequence reservation is logged in the middle of the statement, beside everything its sorts,
 * joins and kept rows hold. It waited in the governor for a commit's whole buffer window, which
 * only that statement could give back: neither ever went on. Law: a statement never waits for
 * memory it holds itself (next/memory/README.md "Waiting for the caller"); it returns PostgreSQL's
 * rows, or fails with 53200 at once and leaves no grant and no scratch page behind. (The engine's
 * own steps: write/statement-own-memory.test.ts.)
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, SEQUENCE_MEMORY_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { Grant } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { watchGrants } from "../write/test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(180_000) });

const MIB = 1024 * 1024;
/** Far above any statement here (each is well under a second), far below the test's own limit. */
const DEADLINE_MS = 15_000;

/** The widths of `t`'s texts: about 7, 13 and 17 MB of rows. */
const WIDTHS = [400, 720, 900];
const load = (table: string, width: number) => [
  `CREATE TABLE ${table}(id INTEGER PRIMARY KEY,g INTEGER NOT NULL,w TEXT NOT NULL)`,
  `INSERT INTO ${table} SELECT g,g%40,repeat(chr(97+g%26),g%19*${String(width)})||g::text FROM generate_series(1,1900) x(g)`,
];
const pg = new PGlite();
beforeAll(async () => {
  await pg.waitReady;
  for (const width of WIDTHS)
    for (const sql of load(`t${String(width)}`, width)) await pg.exec(sql);
}, heavyTestTimeout(60_000));
afterAll(() => pg.close());

/** A statement over `t`, whose sequence `s` starts anew; `made` holds what a write leaves. */
interface Shape {
  readonly name: (typeof SEQUENCE_MEMORY_REACH)[number];
  readonly sql: string;
  /** Statements run before it, and what is read after it. */
  readonly before?: readonly string[];
  readonly after?: string;
}
const SERIAL = ["DROP TABLE IF EXISTS made", "CREATE TABLE made(id SERIAL PRIMARY KEY,w TEXT)"];
const SHAPES: readonly Shape[] = [
  {
    name: "a sort",
    sql: "SELECT nextval('s') n,id,w FROM (SELECT * FROM t ORDER BY w,id) q",
  },
  {
    name: "a sort",
    sql: "SELECT count(*) c,min(n) a,max(n) b,sum(n*length(w))::text d FROM (SELECT nextval('s') n,w FROM (SELECT * FROM t ORDER BY w,id) q) z",
  },
  {
    name: "a join",
    sql: "SELECT count(DISTINCT n) c,min(n) a,max(n) b,sum(length(v)) d FROM (SELECT nextval('s') n,a.w,b.w v FROM t a JOIN t b ON a.w=b.w) q",
  },
  {
    name: "groups",
    sql: "SELECT nextval('s') n,g,m FROM (SELECT g,string_agg(w,',' ORDER BY id) m FROM t WHERE id<700 GROUP BY g ORDER BY g) q",
  },
  {
    name: "a window",
    sql: "SELECT nextval('s') n,id,r FROM (SELECT id,w,row_number() OVER (ORDER BY w,id) r FROM t ORDER BY w,id) q",
  },
  {
    name: "a volatile CTE",
    sql: "WITH c AS (SELECT id k,nextval('s') n,w FROM (SELECT * FROM t ORDER BY id) q) SELECT a.k,b.n,(SELECT count(*) FROM c) c FROM c a JOIN c b ON b.k=a.k WHERE a.n IN (SELECT n FROM c WHERE k%3=1) AND EXISTS(SELECT 1 FROM c d WHERE d.n=a.n AND d.k=a.k)",
  },
  {
    name: "a recursion",
    sql: "WITH RECURSIVE c(k,n,w) AS (SELECT 1,nextval('s'),'r'::text UNION ALL SELECT k+1,nextval('s'),w||k::text FROM c WHERE k<60) SELECT a.k,a.n,b.w FROM c a JOIN c b ON b.k=a.k,(SELECT max(w) m FROM (SELECT * FROM t ORDER BY w OFFSET 1) q) z WHERE z.m IS NOT NULL",
  },
  {
    name: "INSERT with a serial key",
    before: SERIAL,
    sql: "INSERT INTO made(w) SELECT w FROM t ORDER BY w,id",
    after: "SELECT id,w FROM made",
  },
  {
    name: "INSERT with a serial key",
    before: SERIAL,
    sql: "INSERT INTO made(w) SELECT a.w FROM (SELECT * FROM t ORDER BY w,id OFFSET 0) a JOIN t b ON a.id=b.id WHERE b.w<>'' ORDER BY a.w,a.id",
    after: "SELECT id,w FROM made",
  },
  {
    name: "INSERT RETURNING",
    before: SERIAL,
    sql: "INSERT INTO made(w) SELECT w FROM t ORDER BY id RETURNING id,w",
    after: "SELECT count(*) c,max(id) m FROM made",
  },
  {
    name: "UPDATE",
    before: ["DROP TABLE IF EXISTS made", "CREATE TABLE made(id INTEGER PRIMARY KEY,w TEXT)"],
    sql: "INSERT INTO made SELECT nextval('s'),'-' FROM t",
    after:
      "UPDATE made SET w=q.w,id=q.id+nextval('s')*0 FROM (SELECT * FROM t ORDER BY w OFFSET 0) q WHERE q.id=made.id RETURNING made.id,made.w",
  },
  {
    name: "CREATE TABLE AS",
    before: ["DROP TABLE IF EXISTS made"],
    sql: "CREATE TABLE made AS SELECT nextval('s') n,w FROM (SELECT * FROM t ORDER BY w,id) q",
    after: "SELECT n,w FROM made",
  },
];

const text = (rows: ReadonlyArray<Record<string, unknown>>): string[] =>
  rows
    .map((row) =>
      JSON.stringify(Object.values(row), (_, value: unknown) =>
        typeof value === "bigint" ? Number(value) : value,
      ),
    )
    .sort();

it.each(seedsFor("next-sequence-memory", [0x5e91, 0x5e92]))(
  "returns PostgreSQL's rows or 53200, and never waits for its own memory (seed %i)",
  async (seed) => {
    const reach = createReach<string>("sequences and memory", SEQUENCE_MEMORY_REACH);
    const cap = fc.oneof(
      { weight: 3, arbitrary: fc.integer({ min: 32, max: 47 }) },
      { weight: 1, arbitrary: fc.integer({ min: 48, max: 128 }) },
    );
    await fc.assert(
      fc.asyncProperty(
        cap,
        // Memory another owner holds for good: how much it leaves, when that is less than the cap.
        fc.option(fc.integer({ min: 34, max: 44 }), { nil: undefined }),
        fc.constantFrom(...WIDTHS),
        fc.constantFrom(undefined, 200_000, 2_000_000),
        // The statements, each after the writer gave its idle memory away or not, and twice at once
        // or not.
        fc.shuffledSubarray([...SHAPES], { minLength: 4, maxLength: 5 }),
        fc.array(fc.boolean(), { minLength: 5, maxLength: 5 }),
        fc.array(
          fc.integer({ min: 0, max: 3 }).map((x) => x === 0),
          { minLength: 5, maxLength: 5 },
        ),
        async (capMib, leaves, width, logRecycleBytes, shapes, givesAway, twice) => {
          reach.beginHistory();
          const store = await publicOwner({
            capBytes: capMib * MIB,
            ...(logRecycleBytes === undefined ? {} : { tuning: { logRecycleBytes } }),
          });
          const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
          const { governor, path } = store.core.harness;
          const mine = new Set<Grant>();
          watchGrants(governor, (grant) => {
            if (grant.label.startsWith("query#")) mine.add(grant);
          });
          let lasting: Grant | undefined, unregister: (() => void) | undefined;
          const within = async <T>(what: string, work: Promise<T>): Promise<T> => {
            let timer: ReturnType<typeof setTimeout> | undefined;
            const late = new Promise<never>((_, reject) => {
              timer = setTimeout(() => {
                reject(new Error(`No answer in time at ${String(capMib)} MiB: ${what}`));
              }, DEADLINE_MS);
            });
            try {
              return await Promise.race([work, late]);
            } finally {
              clearTimeout(timer);
            }
          };
          /** Rows, or null for a refusal. */
          const run = async (sql: string): Promise<string[] | null> => {
            try {
              const result = await within(sql, db.execute<Record<string, unknown>>(sql));
              return text(result.rows());
            } catch (error) {
              if ((error as { sqlState?: string }).sqlState !== "53200") throw error;
              // Refused for its own size, never for the log of its sequence.
              expect(String(error), sql).not.toMatch(/sequence log/u);
              return null;
            }
          };
          const pgRun = async (sql: string) =>
            text((await pg.query<Record<string, unknown>>(over(sql))).rows);
          const over = (sql: string) => sql.replaceAll(/\bt\b(?!\.)/gu, `t${String(width)}`);
          try {
            for (const sql of load("t", width)) await within(sql, db.execute(sql));
            if (leaves !== undefined && leaves < capMib) {
              lasting = await within(
                "the memory held for good",
                governor.admit({
                  label: "another owner",
                  minimumBytes: (capMib - leaves) * MIB,
                  spillable: false,
                }),
              );
              const { held } = lasting;
              unregister = governor.registerPermanent(() => held, "another owner");
            }
            for (const [index, shape] of shapes.entries()) {
              const giveAway = givesAway[index] === true,
                both = twice[index] === true;
              for (const step of [
                "DROP SEQUENCE IF EXISTS s",
                "CREATE SEQUENCE s",
                ...(shape.before ?? []),
              ]) {
                await pg.exec(step);
                await within(step, db.execute(step));
              }
              if (giveAway) {
                // A request the writer's idle forecasts are given to, as a large read's is.
                const room = governor.capBytes - governor.reserveBytes - governor.permanentBytes;
                const large = await governor
                  .admit({
                    label: "a large read",
                    minimumBytes: room - 3 * MIB,
                    spillable: false,
                    signal: AbortSignal.timeout(500),
                  })
                  .catch(() => null);
                large?.close();
                if (large !== null) reach.reach("the writer's idle memory was given away");
              }
              const expected = await pgRun(shape.sql);
              const reads = shape.after === undefined;
              if (both && reads) {
                // Two at once share the numbers: each still has its own, and all its other rows.
                const answers = await Promise.all([run(shape.sql), run(shape.sql)]);
                for (const answer of answers)
                  if (answer !== null) expect(answer.length, shape.sql).toBe(expected.length);
                if (!answers.includes(null)) reach.reach("two statements at once");
              } else {
                const actual = await run(shape.sql);
                if (actual === null) reach.reach("no room for a statement");
                else {
                  expect(actual, over(shape.sql)).toEqual(expected);
                  reach.reach("completes");
                  reach.reach(shape.name);
                  reach.reach(capMib < 48 ? "a cap below 48 MiB" : "a cap of 48 MiB or more");
                  if (lasting !== undefined) reach.reach("memory held for good beside it");
                  if (shape.after !== undefined) {
                    const after = await run(shape.after);
                    const expectedAfter = await pgRun(shape.after);
                    if (after !== null) expect(after, over(shape.after)).toEqual(expectedAfter);
                  }
                }
              }
              // The owner ends a statement a turn after its last answer.
              const open = () =>
                store.core.spill.bytesInUse > 0 || [...mine].some(({ held }) => held > 0);
              for (let turn = 0; turn < 200 && open(); turn += 1)
                await new Promise((resolve) => setTimeout(resolve, 5));
              expect(
                [...mine].filter((grant) => grant.held > 0).map((grant) => grant.label),
                `what ${shape.sql} still holds`,
              ).toEqual([]);
              mine.clear();
              expect(store.core.spill.bytesInUse, shape.sql).toBe(0);
            }
            if (path.maintenance.recycles > 0) reach.reach("a log recycle");
            expect(path.failure).toBeNull();
          } finally {
            unregister?.();
            lasting?.close();
            await within("the close", db.close());
            await within("the owner's close", store.close());
          }
        },
      ),
      // A statement that waits takes its whole deadline: the case is reported as it was found.
      { seed, numRuns: 16, endOnFailure: true },
    );
    reach.assertReached();
  },
);

/**
 * A commit keeps nothing for itself, so it named nothing, and its growth counted as the writer's
 * own background work: that is never refused, and waited for good for the rows of its own
 * transaction. CREATE TABLE AS commits like this, as DDL and COMMIT do.
 */
it("completes or refuses a commit that has no room beside its own rows", async () => {
  const seen = new Set<string>();
  for (const leaves of [34, 36, 38]) {
    const store = await publicOwner({ capBytes: 113 * MIB });
    const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
    const { governor } = store.core.harness;
    try {
      for (const sql of load("t", 400)) await db.execute(sql);
      const lasting = await governor.admit({
        label: "another owner",
        minimumBytes: (113 - leaves) * MIB,
        spillable: false,
      });
      const { held } = lasting;
      const unregister = governor.registerPermanent(() => held, "another owner");
      const created = await Promise.race([
        db.execute("CREATE TABLE made AS SELECT id,w FROM (SELECT * FROM t ORDER BY w,id) q").then(
          () => "completes",
          (error: unknown) => String((error as { sqlState?: string }).sqlState),
        ),
        new Promise<string>((resolve) =>
          setTimeout(() => {
            resolve("waits");
          }, DEADLINE_MS),
        ),
      ]);
      unregister();
      lasting.close();
      expect(["completes", "53200"], `with ${String(leaves)} MiB left`).toContain(created);
      seen.add(created);
      // Nothing of a refused one is left, and the writer goes on.
      if (created === "53200")
        await db.execute("CREATE TABLE made AS SELECT id,w FROM t ORDER BY id");
      const rows = (await db.execute("SELECT count(*) c,max(id) m FROM made")).rows();
      expect(text(rows as Array<Record<string, unknown>>)).toEqual(["[1900,1900]"]);
    } finally {
      await db.close();
      await store.close();
    }
  }
  expect([...seen].sort()).toEqual(["53200", "completes"]);
});

/**
 * A read's `nextval` waits for a transaction that restarted the sequence, with all the read holds.
 * The transaction counted that memory as coming back once the read finished, and waited for it:
 * each waited for the other. It is refused, retryable, and the read goes on when it has ended.
 */
it("refuses a transaction the memory of a read that waits for it", async () => {
  const seen = new Set<string>();
  for (const cap of [36, 40, 96]) {
    const store = await publicOwner({ capBytes: cap * MIB });
    const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
    try {
      for (const sql of [
        ...load("t", 720),
        "CREATE TABLE made(id SERIAL PRIMARY KEY,w TEXT)",
        "INSERT INTO made(w) VALUES ('a')",
      ])
        await db.execute(sql);
      const { governor } = store.core.harness;
      let held = 0;
      let read: Promise<number> | undefined;
      const outcome = await Promise.race([
        db
          .transaction(async (transaction) => {
            await transaction.execute("TRUNCATE made RESTART IDENTITY");
            read = db
              .execute("SELECT nextval('made_id_seq') n,w FROM (SELECT * FROM t ORDER BY w,id) q")
              .then((result) => result.rows().length);
            // Until the read has sorted its rows and waits for this transaction.
            const until = Date.now() + DEADLINE_MS / 2;
            while (held < MIB && Date.now() < until) {
              await new Promise((resolve) => setTimeout(resolve, 5));
              held = governor.callerHeldBytes;
            }
            await transaction.execute(
              "INSERT INTO made(w) SELECT w FROM (SELECT * FROM t ORDER BY w,id) q",
            );
          })
          .then(
            () => "completes",
            (error: unknown) => String((error as { sqlState?: string }).sqlState),
          ),
        new Promise<string>((resolve) =>
          setTimeout(() => {
            resolve("waits");
          }, DEADLINE_MS),
        ),
      ]);
      expect(["completes", "53200"], `at ${String(cap)} MiB`).toContain(outcome);
      seen.add(outcome);
      expect(held).toBeGreaterThan(MIB);
      expect(await read).toBe(1900);
    } finally {
      // Not for good when the two wait for each other: the answer above is what says so.
      const closed = db.close().then(() => store.close());
      await Promise.race([closed, new Promise((resolve) => setTimeout(resolve, 5000))]);
    }
  }
  expect([...seen].sort()).toEqual(["53200", "completes"]);
});
