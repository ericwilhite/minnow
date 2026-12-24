/**
 * Writers, large reads and maintenance together under a cap that holds only one of them at a time.
 *
 * Law (next/README.md, "Holder priority"): an admission within the usable cap is served once the
 * holders ahead of it finish, and one that never can be is refused with 53200. So every statement
 * ends: with its answer, or with a refusal that changed nothing. At the end the rows are those
 * the statements that succeeded left, and `checkIntegrity()` finds nothing.
 *
 * Found with this load (2026-12-23), at 32 MB, by a review of `checkIntegrity()`: every statement
 * stopped for good. testing/publication-refusal.test.ts and testing/index-change-flush.test.ts
 * pin its two causes, and testing/optional-probe.test.ts the request the others queued behind;
 * this suite keeps the load itself, since the next cause will be another one.
 *
 * A statement that waits is not left to the test's timeout: the governor names the waiter and
 * every holder after `STALL_MS` without progress, and `NOTHING_ENDS_MS` without any statement
 * ending fails with what each session was running (a wait outside the governor, as for a lock).
 */
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, MIXED_LOAD_PRESSURE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 180_000 });

const SUITE = "mixed load pressure";
const reach = createReach(SUITE, MIXED_LOAD_PRESSURE_REACH);
const ROWS = 12_000;
const STALL_MS = 15_000;
const NOTHING_ENDS_MS = 30_000;
/** How long a case starts new statements for. */
const LOAD_MS = 5_000;

const stall = Governor.stallAfterMs;
beforeEach(() => {
  Governor.stallAfterMs = STALL_MS;
});
afterEach(() => {
  Governor.stallAfterMs = stall;
});

/**
 * Refusals for memory that do not yet carry SQLSTATE 53200, found with this load and reported with
 * it: a spilling GROUP BY's output (`HashHeadroomError`), and `checkIntegrity()`'s own metadata reads
 * (`ParseBudgetError`). They end the statement and change nothing, so they are not this suite's
 * law; remove each here when it is typed. Any other error fails the case, and so does one of these
 * from any other statement.
 */
const UNTYPED_REFUSALS: Readonly<Record<string, string>> = {
  "GROUP BY k": "HashHeadroomError",
  "GROUP BY n, k": "HashHeadroomError",
  "checkIntegrity()": "ParseBudgetError",
};

const MIXES = ["check", "reindex", "compact", "group", "cursor"] as const;
type Mix = (typeof MIXES)[number];

const seeds = seedsFor(SUITE, [1, 2]);
it.each(MIXES.flatMap((mix) => seeds.map((seed) => [mix, seed] as const)))(
  "every statement ends beside %s (seed %i)",
  async (mix: Mix, seed) => {
    reach.beginHistory();
    const random = mulberry32(seed * 31);
    const owner = await publicOwner({ capBytes: 32 * 1024 * 1024, memtableRows: 512 });
    const db = new MinnowDatabaseClient(owner.client, {
      ready: Promise.resolve(),
      status: () => "ready",
      subscribeStatus: () => () => undefined,
      close: () => owner.close(),
    });
    const { path } = owner.core.harness;
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT, n INT)");
    await db.execute(
      "INSERT INTO t SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE md5(g::text) || repeat('y', g % 700) END, " +
        `g % 100 FROM generate_series(1, ${String(ROWS)}) s(g)`,
    );
    await db.execute("CREATE INDEX t_k ON t (k)");
    await db.execute("CREATE INDEX t_n ON t (n, k)");
    await path.quiesce();
    /** `n` of every row the statements that succeeded left. */
    const rows = new Map(Array.from({ length: ROWS }, (_, k) => [k + 1, (k + 1) % 100]));

    const running = new Map<string, string>();
    let ended = 0,
      over = false;
    let fail: (error: Error) => void = () => undefined;
    const failed = new Promise<never>((_, reject) => {
      fail = reject;
    });
    failed.catch(() => undefined);
    /** Runs one statement of `session`; false when it was refused for memory. */
    const run = async (session: string, name: string, work: () => Promise<unknown>) => {
      running.set(session, name);
      try {
        await work();
        return true;
      } catch (error) {
        const { name: kind, sqlState } = error as Error & { sqlState?: string };
        if (sqlState !== "53200" && kind !== UNTYPED_REFUSALS[name]) throw error;
        return false;
      } finally {
        running.delete(session);
        ended++;
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    };
    const anyId = () => 1 + Math.floor(random() * ROWS);
    const update = async () => {
      const id = anyId();
      if (
        await run("update", "UPDATE", () =>
          db.execute("UPDATE t SET n = n + 1 WHERE id = $1", [id]),
        )
      ) {
        const n = rows.get(id);
        if (n !== undefined) rows.set(id, n + 1);
      }
    };
    const group = async () => {
      await run("group", "GROUP BY k", async () => {
        const result = await db.query("SELECT k, count(*) AS c FROM t GROUP BY k ORDER BY k DESC");
        const counted = result.rows().reduce((sum, row) => sum + Number(row.c), 0);
        // One snapshot's rows: no more than there were at first, no fewer than there are now.
        expect(counted).toBeLessThanOrEqual(ROWS);
        expect(counted).toBeGreaterThanOrEqual(rows.size - 1);
      });
    };
    const joinThenDelete = async () => {
      await run("join", "join", () =>
        db.query("SELECT a.k FROM t a JOIN t b ON a.k = b.k ORDER BY a.n, a.k"),
      );
      const id = anyId();
      if (await run("join", "DELETE", () => db.execute("DELETE FROM t WHERE id = $1", [id])))
        rows.delete(id);
    };
    const beside: Record<Mix, () => Promise<unknown>> = {
      check: async () => {
        expect((await db.checkIntegrity()).issues).toEqual([]);
      },
      reindex: () => db.reindex("t", "t_k"),
      compact: () => db.compact(),
      group: () => db.query("SELECT n, k, count(*) AS c FROM t GROUP BY n, k ORDER BY 1, 2"),
      cursor: async () => {
        let read = 0;
        for await (const row of db.cursor("SELECT id, k, n FROM t ORDER BY k, id")) {
          void row;
          // Left open for a while with its memory held, then closed early.
          if (++read % 500 === 0) await new Promise((resolve) => setTimeout(resolve, 5));
          if (read === 4_000) break;
        }
      },
    };
    const statement: Partial<Record<Mix, string>> = {
      check: "checkIntegrity()",
      group: "GROUP BY n, k",
    };
    const besideOnce = async () => {
      if (await run(mix, statement[mix] ?? mix, beside[mix]))
        reach.reach(`${mix} finished beside the load`);
    };
    const until = Date.now() + LOAD_MS;
    const loop = async (step: () => Promise<void>) => {
      while (Date.now() < until && !over) await step();
    };
    let seen = -1;
    const watch = setInterval(() => {
      if (ended === seen) {
        const { frozenMemtables } = path.stats();
        fail(
          new Error(
            `No statement ended for ${String(NOTHING_ENDS_MS)} ms. Still running: ` +
              [...running].map(([session, name]) => `${session}: ${name}`).join("; ") +
              `. Writer: ${String(frozenMemtables)} frozen memtables, ` +
              `${String(path.pendingIndexBuilds)} pending index builds; ` +
              `${String(owner.core.harness.governor.usedBytes)} bytes used`,
          ),
        );
      }
      seen = ended;
    }, NOTHING_ENDS_MS);
    let finished = false;
    try {
      await Promise.race([
        Promise.all([update, group, joinThenDelete, besideOnce].map(loop)),
        failed,
      ]);
      const last = async () => {
        await path.quiesce();
        expect(path.failure).toBeNull();
        const stored = await db.query("SELECT id, n FROM t ORDER BY id");
        const wanted = [...rows].sort(([a], [b]) => a - b);
        expect(stored.rows().map((row) => [row.id, row.n])).toEqual(wanted);
        expect(await db.checkIntegrity()).toMatchObject({ ok: true });
      };
      running.set("after the load", "reading every row back");
      await Promise.race([last(), failed]);
      finished = true;
    } finally {
      over = true;
      clearInterval(watch);
      // A stuck owner cannot close; the failure above is the report.
      if (finished) await owner.close();
      else void owner.close().catch(() => undefined);
    }
  },
);

afterAll(() => {
  reach.assertReached();
});
